"""Keep request-intersection screens separate from subscriber billing totals."""

from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import sessionmaker

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import app
import db
from db import (
    Base,
    Lead,
    LeadAttributionEvent,
    Offer,
    OfferWorkerFinal,
    SubscriberParticipation,
    SubscriberProjectFinal,
    SubscriberProjectFinalLine,
    Worker,
    WorkerOfferLink,
)


def main() -> int:
    with TemporaryDirectory(prefix="subscriber_request_overlap_") as temp_dir:
        engine = create_engine(f"sqlite:///{Path(temp_dir) / 'overlap.sqlite3'}")
        Session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
        Base.metadata.create_all(engine)
        original_session = app.session
        original_db_session = db.session
        app.session = lambda: Session()
        db.session = lambda: Session()
        try:
            now = datetime(2026, 9, 1, 10, 0, tzinfo=timezone.utc)
            request_link = "https://t.me/+subscriber-requests"
            subscriber_link = "https://t.me/+subscriber-billable"
            external_link = "https://t.me/+subscriber-external-admin"
            with Session.begin() as s:
                request_worker = Worker(tg_id=89001, display_name="Requests owner", is_approved=True)
                subscriber_worker = Worker(tg_id=89002, display_name="Subscribers owner", is_approved=True)
                offer = Offer(
                    title="Subscriber request intersections",
                    channel_id=-10089001,
                    billing_basis="subscriber",
                    join_mode="direct",
                    price_uah=500,
                    description="",
                    is_open=True,
                    start_at=now - timedelta(hours=1),
                )
                s.add_all([request_worker, subscriber_worker, offer])
                s.flush()
                request_link_row = WorkerOfferLink(
                    worker_id=request_worker.id,
                    offer_id=offer.id,
                    invite_link=request_link,
                    invite_code="subscriber-requests",
                    link_name="Requests link",
                )
                subscriber_link_row = WorkerOfferLink(
                    worker_id=subscriber_worker.id,
                    offer_id=offer.id,
                    invite_link=subscriber_link,
                    invite_code="subscriber-billable",
                    link_name="Subscribers link",
                )
                s.add_all([request_link_row, subscriber_link_row])
                s.flush()
                offer_id = int(offer.id)
                request_worker_id = int(request_worker.id)
                subscriber_worker_id = int(subscriber_worker.id)
                subscriber_link_id = int(subscriber_link_row.id)
                s.add_all([
                    Lead(
                        offer_id=offer_id,
                        worker_id=request_worker_id,
                        user_tg_id=user_id,
                        source_channel_id=offer.channel_id,
                        invited_by_link=request_link,
                        invited_by_code="subscriber-requests",
                        worker_price_uah=0,
                        created_at=now,
                    )
                    for user_id in (89101, 89102)
                ])
                s.add(SubscriberParticipation(
                    offer_id=offer_id,
                    channel_id=offer.channel_id,
                    user_tg_id=89103,
                    first_episode_id=1,
                    current_episode_id=1,
                    first_worker_id=subscriber_worker_id,
                    first_worker_offer_link_id=subscriber_link_id,
                    current_worker_id=subscriber_worker_id,
                    current_worker_offer_link_id=subscriber_link_id,
                    current_joined_at=now,
                    source_confidence="telegram_link_exact",
                    is_present=True,
                    is_eligible=True,
                    is_billable=True,
                    rate_cents=500,
                    latest_event_id=1,
                ))
                s.add_all([
                    LeadAttributionEvent(
                        user_tg_id=89100,
                        source_channel_id=offer.channel_id,
                        previous_offer_id=offer_id,
                        previous_worker_id=request_worker_id,
                        previous_invite_link=request_link,
                        new_invite_link=external_link,
                        attribution_kind="untracked",
                        occurred_at=now,
                    ),
                    LeadAttributionEvent(
                        user_tg_id=89101,
                        source_channel_id=offer.channel_id,
                        previous_invite_link=external_link,
                        new_offer_id=offer_id,
                        new_worker_id=request_worker_id,
                        new_invite_link=request_link,
                        attribution_kind="tracked",
                        occurred_at=now,
                    ),
                ])

            def assert_request_totals(*, closed: bool) -> None:
                with Session() as s:
                    assert app._get_effective_offer_total_leads(s, offer_id) == 1
                    worker_report = app._get_offer_worker_overlap_rows(s, offer_id)
                    by_worker = {
                        int(row["worker_id"]): row for row in worker_report["rows"]
                    }
                    assert by_worker[request_worker_id]["current_leads"] == 2
                    assert by_worker[subscriber_worker_id]["current_leads"] == 0
                    assert by_worker[request_worker_id]["outgoing_users"] == 1
                    assert by_worker[request_worker_id]["incoming_users"] == 1
                    assert worker_report["accepted_total"] == 2
                    assert worker_report["has_manual_review"] is False
                    link_report = app._get_offer_link_overlap_rows(s, offer_id)
                    by_link = {
                        str(row["invite_link"]): row for row in link_report["rows"]
                    }
                    assert link_report["current_total"] == 2
                    assert link_report["links_current_total"] == 2
                    assert link_report["breakdown_is_exact"] is True
                    assert by_link[request_link]["current_leads"] == 2
                    assert by_link[subscriber_link]["current_leads"] == 0
                    assert by_link[request_link]["outgoing_users"] == 1
                    assert by_link[request_link]["incoming_users"] == 1
                    assert external_link not in by_link
                    if closed:
                        assert link_report["breakdown_source"] == "live_requests"
                        assert s.scalar(select(func.count(OfferWorkerFinal.id))) == 0
                worker_view = app._build_admin_offer_overlap_view(offer_id)
                link_view = app._build_admin_offer_link_overlap_view(offer_id)
                assert worker_view is not None and link_view is not None
                assert "Requests owner" in worker_view[0]
                assert "Заявок в учёте: *2*" in worker_view[0]
                assert "В истории ушло: *1* человек" in worker_view[0]
                assert "В истории пришло: *1* человек" in worker_view[0]
                assert "Заявок в учёте: *2*" in link_view[0]
                assert all(
                    "Учёт заявок. Подписчики к оплате — в основной статистике." in view[0]
                    for view in (worker_view, link_view)
                )
                assert "старом закрытом проекте" not in link_view[0]
                assert "не показано" not in link_view[0]
                billing_links_view = app._build_admin_offer_links_list_view(offer_id)
                assert billing_links_view is not None
                assert "Subscribers owner* — *1 подписчик*" in billing_links_view[0]
                billing_buttons = [button.text for row in billing_links_view[1].inline_keyboard
                                   for button in row]
                assert any("Subscribers owner" in text and "1 подписчик" in text
                           for text in billing_buttons)

            assert_request_totals(closed=False)
            with Session.begin() as s:
                offer = s.get(Offer, offer_id)
                offer.is_open = False
                offer.stop_at = now + timedelta(hours=1)
                final = SubscriberProjectFinal(
                    offer_id=offer_id,
                    status="ready",
                    stop_at=offer.stop_at,
                    quantity=1,
                    gross_cents=500,
                    finalized_at=offer.stop_at,
                )
                s.add(final)
                s.flush()
                s.add(SubscriberProjectFinalLine(
                    final_id=final.id,
                    offer_id=offer_id,
                    channel_id=offer.channel_id,
                    user_tg_id=89103,
                    worker_id=subscriber_worker_id,
                    worker_offer_link_id=subscriber_link_id,
                    membership_episode_id=1,
                    rate_cents=500,
                    amount_cents=500,
                    source_confidence="telegram_link_exact",
                    joined_at=now,
                    final_version=1,
                ))
            assert_request_totals(closed=True)
        finally:
            app.session = original_session
            db.session = original_db_session
            engine.dispose()
    print("OK: subscriber request-overlap UI checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
