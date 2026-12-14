"""Project order, phone layout and pagination using disposable SQL and fake I/O."""

# ruff: noqa: E402 -- choose disposable SQL before application imports.
from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from html.parser import HTMLParser
from pathlib import Path
import re
import sys
from unittest.mock import AsyncMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import check_profile_autoresponder as fixture
from aiogram.client.session.aiohttp import AiohttpSession
from owner_economics import build_owner_global_snapshot

app, db = fixture.app, fixture.db


class TableColumns(HTMLParser):
    def __init__(self):
        super().__init__()
        self.columns = []
        self.current = 0

    def handle_starttag(self, tag, attrs):
        if tag == "tr":
            self.current = 0
        elif tag in {"td", "th"}:
            self.current += 1

    def handle_endtag(self, tag):
        if tag == "tr":
            self.columns.append(self.current)


def view(page, page_number=0, *, owner=True, scope="all"):
    return app._build_global_statistics_view_sync(
        page=page,
        scope=scope,
        offset=0,
        list_page=page_number,
        force_quality_refresh=False,
        owner_view=owner,
    )


def collect(page, *, owner=True, scope="all"):
    first = view(page, owner=owner, scope=scope)
    pages = [first] + [
        view(page, i, owner=owner, scope=scope) for i in range(1, first["total_pages"])
    ]
    ids = []
    for content in pages:
        assert app._global_stats_page_fits(
            content["rich_html"], content["fallback_html"]
        )
        page_ids = list(map(int, re.findall(r"#(\d+) ", content["fallback_html"])))
        assert 1 <= len(page_ids) <= 4, "Too many project cards for a phone page"
        ids.extend(page_ids)
    return ids, pages


def check():
    db.ensure_schema()
    stamp = datetime.now(timezone.utc) - timedelta(minutes=5)
    with db.session() as s, s.begin():
        owner = db.Worker(tg_id=999, display_name="Owner", is_approved=True)
        worker = db.Worker(tg_id=1001, display_name="Worker", is_approved=True)
        s.add_all([owner, worker])
        s.flush()
        worker_id = worker.id
        offer_ids = []
        for i in range(1, 36):
            title = f"Проект {i}: длинное название для проверки телефона"
            if i == 17:
                title = "Проект <control> & проверка"
            offer = db.Offer(
                title=title,
                description="",
                channel_id=-10092000 - i,
                is_open=bool(i % 2),
                price_uah=100,
                customer_rate_cents=None if i == 14 else 175,
                start_at=stamp - timedelta(days=2),
                stop_at=None if i % 2 else stamp + timedelta(minutes=1),
            )
            s.add(offer)
            s.flush()
            offer_ids.append(offer.id)
            # Deliberately different counts put the service's traffic ranking
            # into a different order than offer numbers.
            for ordinal in range(i % 5 + 2):
                s.add(
                    db.Lead(
                        offer_id=offer.id,
                        worker_id=owner.id if ordinal == 0 else worker.id,
                        user_tg_id=920000 + i * 10 + ordinal,
                        source_channel_id=offer.channel_id,
                        invited_by_link=f"https://t.me/+Mobile{i}",
                        worker_price_uah=100,
                        created_at=stamp,
                    )
                )
            s.flush()
            if not offer.is_open:
                app._freeze_offer_worker_finals(s, offer.id)

    with db.session() as s:
        expected = build_owner_global_snapshot(s, owner_tg_ids=[999])["owner_totals"]
    newest_first = offer_ids[::-1]
    checked = 0
    for owner_view in (True, False):
        for page in ("projects", "economics") if owner_view else ("projects",):
            for scope in ("all", "week", "month"):
                ordered, pages = collect(page, owner=owner_view, scope=scope)
                assert ordered == newest_first, (
                    "Projects are not ordered from newest to oldest",
                    page,
                    scope,
                    ordered,
                )
                assert len(pages) > 1, "Fixture must exercise more than one page"
                for content in pages:
                    checked += 1
                    if owner_view:
                        assert content["snapshot"]["owner_totals"] == expected
                        parser = TableColumns()
                        parser.feed(content["rich_html"])
                        assert parser.columns and max(parser.columns) == 2
                    else:
                        assert "Цена заказчика" not in content["fallback_html"]
                assert any("&lt;control&gt; &amp;" in p["fallback_html"] for p in pages)
                if page == "economics":
                    assert all(
                        "Из них учтено в прибыли: "
                        + app._global_stats_money(expected["priced_worker_cost_cents"])
                        in p["fallback_html"]
                        for p in pages
                    )
                    assert all("Выручка:" in p["fallback_html"] for p in pages)
                    assert all(
                        not any(
                            "Выручка:" in line and "Трафферам:" in line
                            for line in p["fallback_html"].splitlines()
                        )
                        for p in pages
                    )

    # A refresh after traffic changes must not move offers between list pages.
    with db.session() as s, s.begin():
        s.add(
            db.Lead(
                offer_id=offer_ids[0],
                worker_id=worker_id,
                user_tg_id=9999101,
                source_channel_id=-10092001,
                invited_by_link="https://t.me/+Mobile1",
                worker_price_uah=100,
                created_at=datetime.now(timezone.utc) - timedelta(seconds=1),
            )
        )
    for page in ("projects", "economics"):
        assert collect(page)[0] == newest_first

    for owner_view in (True, False):
        for page in app._GLOBAL_STATS_PAGES:
            if page == "economics" and not owner_view:
                continue  # The public renderer normalizes this private route.
            keyboard = app._global_stats_keyboard(
                page, "all", 0, show_owner_economics=owner_view
            )
            assert all(len(row) <= 2 for row in keyboard.inline_keyboard)
            labels = [b.text for row in keyboard.inline_keyboard for b in row]
            callbacks = [
                b.callback_data for row in keyboard.inline_keyboard for b in row
            ]
            if owner_view and page == "economics":
                assert "• Экономика" in labels
            assert (
                any(str(cb).startswith("adm_global:economics:") for cb in callbacks)
                == owner_view
            )
            assert (
                "• За всё время" in labels
                if page not in {"weeks", "months", "quality"}
                else True
            )
    print(
        f"GLOBAL_STATS_MOBILE_OK {checked} pages; ordered IDs, two columns, refresh and private data",
        flush=True,
    )
    if "--preview" in sys.argv:
        print(view("economics")["fallback_html"], flush=True)


if __name__ == "__main__":
    try:
        with patch.object(
            AiohttpSession,
            "make_request",
            AsyncMock(side_effect=AssertionError("LIVE_NETWORK_FORBIDDEN")),
        ):
            check()
    finally:
        db.engine.dispose()
        asyncio.run(db.async_engine.dispose())
        fixture.scratch.cleanup()
