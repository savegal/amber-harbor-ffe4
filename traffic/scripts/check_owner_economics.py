"""Integration checks for owner-only prices against real billable ledgers."""

from __future__ import annotations

import asyncio
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from sqlalchemy import create_engine, inspect, select
from sqlalchemy.orm import sessionmaker

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import app
import db
from db import (
    Base, Lead, Offer, OfferCustomerRateRevision, SubscriberCountCorrection,
    SubscriberFinalDiscrepancy, SubscriberParticipation, SubscriberProjectFinal,
    SubscriberProjectFinalLine,
    Worker,
)
from owner_economics import (
    economics_for_offer, economics_from_global_snapshot, economics_totals,
    set_customer_rate_tx,
)
from stats_service import build_admin_global_snapshot


class _State:
    def __init__(self, data: dict[str, object], current_state=None):
        self.data = dict(data)
        self.current_state = current_state

    async def get_data(self):
        return dict(self.data)

    async def update_data(self, **values):
        self.data.update(values)

    async def set_state(self, value):
        self.current_state = value

    async def get_state(self):
        return getattr(self.current_state, "state", self.current_state)

    async def clear(self):
        self.data.clear()
        self.current_state = None


class _Message:
    def __init__(self, user_id: int, text: str = ""):
        self.from_user = SimpleNamespace(id=user_id)
        self.chat = SimpleNamespace(type="private")
        self.text = text
        self.rendered = []

    async def answer(self, text, **kwargs):
        self.rendered.append(str(text))

    async def edit_text(self, text, **kwargs):
        self.rendered.append(str(text))


class _Callback:
    def __init__(self, user_id: int, data: str):
        self.from_user = SimpleNamespace(
            id=user_id, username="owner", full_name="Владелец",
        )
        self.message = _Message(user_id)
        self.data = data
        self.answers = []

    async def answer(self, *args, **kwargs):
        self.answers.append((args, kwargs))


def main() -> int:
    now = datetime(2026, 9, 25, 12, tzinfo=timezone.utc)
    with TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        # Verify upgrade from a database that predates the new column.
        legacy_engine = create_engine(f"sqlite:///{Path(tmp) / 'legacy.sqlite3'}")
        with legacy_engine.begin() as con:
            con.exec_driver_sql("CREATE TABLE offers (id INTEGER PRIMARY KEY, price_uah INTEGER)")
        original_engine = db.engine
        try:
            db.engine = legacy_engine
            db._migrate_offer_customer_rate_column()
            db._migrate_offer_customer_rate_column()
            assert "customer_rate_cents" in {
                column["name"] for column in inspect(legacy_engine).get_columns("offers")
            }
            assert "owner_approval_pending" in {
                column["name"] for column in inspect(legacy_engine).get_columns("offers")
            }
        finally:
            db.engine = original_engine
            legacy_engine.dispose()

        engine = create_engine(f"sqlite:///{Path(tmp) / 'economics.sqlite3'}", future=True)
        Base.metadata.create_all(engine)
        Session = sessionmaker(bind=engine, expire_on_commit=False)
        with Session() as s:
            first = Worker(tg_id=101, display_name="Первый", is_approved=True)
            second = Worker(tg_id=102, display_name="Второй", is_approved=True)
            admin = Worker(tg_id=999, display_name="Админ", is_approved=True)
            s.add_all([first, second, admin])
            s.flush()
            requests = Offer(
                title="Заявки", channel_id=-1001, price_uah=100,
                customer_rate_cents=150, description="", is_open=True, start_at=now,
            )
            reopened = Offer(
                title="Новый оффер на том же канале", channel_id=-1001, price_uah=100,
                description="", is_open=False, start_at=now, stop_at=now,
            )
            subscriber = Offer(
                title="Подписчики", channel_id=-1002, price_uah=100,
                customer_rate_cents=150, billing_basis="subscriber", join_mode="direct",
                finalization_status="ready", description="", is_open=False,
                start_at=now, stop_at=now,
            )
            open_subscriber = Offer(
                title="Открытые подписчики", channel_id=-1003, price_uah=100,
                customer_rate_cents=150, billing_basis="subscriber", join_mode="direct",
                description="", is_open=True, start_at=now,
            )
            s.add_all([requests, reopened, subscriber, open_subscriber])
            s.flush()
            s.add_all([
                Lead(worker_id=first.id, offer_id=requests.id, user_tg_id=1,
                     source_channel_id=-1001, invited_by_link="a", worker_price_uah=100, created_at=now),
                Lead(worker_id=first.id, offer_id=requests.id, user_tg_id=2,
                     source_channel_id=-1001, invited_by_link="a", worker_price_uah=100, created_at=now),
                Lead(worker_id=second.id, offer_id=requests.id, user_tg_id=3,
                     source_channel_id=-1001, invited_by_link="b", worker_price_uah=120, created_at=now),
                Lead(worker_id=admin.id, offer_id=requests.id, user_tg_id=4,
                     source_channel_id=-1001, invited_by_link="admin", worker_price_uah=100, created_at=now),
                Lead(worker_id=first.id, offer_id=reopened.id, user_tg_id=1,
                     source_channel_id=-1001, invited_by_link="new", worker_price_uah=100, created_at=now),
            ])
            final = SubscriberProjectFinal(
                offer_id=subscriber.id, status="ready", stop_at=now,
                quantity=2, gross_cents=200,
            )
            s.add(final)
            s.flush()
            for user_id in (11, 12):
                s.add(SubscriberProjectFinalLine(
                    final_id=final.id, offer_id=subscriber.id, channel_id=-1002,
                    user_tg_id=user_id, worker_id=first.id, membership_episode_id=user_id,
                    rate_cents=100, amount_cents=100,
                    source_confidence="telegram_link_exact", joined_at=now,
                    final_version=1,
                ))
            s.add(SubscriberCountCorrection(
                operation_key="test-correction", offer_id=subscriber.id,
                worker_id=first.id, worker_offer_link_id=None,
                baseline_count=2, previous_count=2, accepted_count=1,
                previous_amount_cents=200, accepted_amount_cents=100,
                correction_revision=1, reason_code="bad_audience", admin_tg_id=999,
            ))
            s.add(SubscriberParticipation(
                offer_id=open_subscriber.id, channel_id=-1003, user_tg_id=21,
                first_episode_id=21, current_episode_id=21,
                first_worker_id=second.id, current_worker_id=second.id,
                current_joined_at=now, source_confidence="telegram_link_exact",
                is_present=True, is_eligible=True, is_billable=True,
                rate_cents=120, latest_event_id=21,
            ))
            s.flush()
            snapshot = build_admin_global_snapshot(s, exclude_worker_tg_ids=[999])
            all_sources_snapshot = build_admin_global_snapshot(s)
            rows = economics_from_global_snapshot(
                s, snapshot, include_open_subscriber_forecast=True,
                quantity_snapshot=all_sources_snapshot,
            )
            by_id = {row.offer_id: row for row in rows}
            assert (by_id[requests.id].quantity, by_id[requests.id].worker_cost_cents,
                    by_id[requests.id].revenue_cents, by_id[requests.id].profit_cents) == (4, 320, 600, 280)
            assert by_id[reopened.id].quantity == 1
            assert by_id[reopened.id].profit_cents is None
            assert (by_id[subscriber.id].quantity, by_id[subscriber.id].worker_cost_cents,
                    by_id[subscriber.id].profit_cents) == (1, 100, 50)
            assert (by_id[open_subscriber.id].status, by_id[open_subscriber.id].quantity,
                    by_id[open_subscriber.id].profit_cents) == ("forecast", 1, 30)
            assert economics_totals(rows)["profit_cents"] == 330  # forecast excluded
            card = economics_for_offer(s, requests, excluded_worker_tg_ids=[999])
            assert (card.quantity, card.worker_cost_cents, card.profit_cents) == (4, 320, 280)
            from stats_service import (build_worker_total_snapshot, build_worker_period_snapshots,
                                       build_worker_offer_stats_rows, build_worker_my_stats_snapshot)
            assert build_worker_total_snapshot(s, admin.id)["lead_earned_cents"] == 100
            assert build_worker_total_snapshot(s, admin.id, customer_rates=True)["lead_earned_cents"] == 150
            windows = {"inside": (now - timedelta(seconds=1), now + timedelta(seconds=1)),
                       "outside": (now + timedelta(seconds=1), None)}
            owner_periods = build_worker_period_snapshots(s, admin.id, windows, customer_rates=True)
            assert owner_periods["inside"]["lead_earned_cents"] == 150
            assert owner_periods["outside"]["lead_earned_cents"] == 0
            owner_offers = build_worker_offer_stats_rows(s, admin.id, customer_rates=True)
            assert next(row for row in owner_offers if row["offer_id"] == requests.id)["total_earned_cents"] == 150
            owner_summary = build_worker_my_stats_snapshot(
                s, admin.id, now + timedelta(seconds=1), timezone.utc, customer_rates=True)
            assert owner_summary["total"]["lead_earned_cents"] == 150
            assert owner_summary["today"]["lead_earned_cents"] == 150
            assert build_worker_total_snapshot(s, first.id)["lead_earned_cents"] == 300
            customer_first = build_worker_total_snapshot(s, first.id, customer_rates=True)
            assert customer_first["subscriber_earned_cents"] == 150
            assert customer_first["total_earned_cents"] == 450
            assert customer_first["owner_unpriced"] is True
            assert economics_for_offer(s, subscriber).profit_cents == 50
            assert economics_for_offer(s, open_subscriber).profit_cents == 30
            period_rows = economics_from_global_snapshot(
                s, snapshot, include_open_subscriber_forecast=False,
                quantity_snapshot=all_sources_snapshot,
            )
            assert {row.offer_id: row for row in period_rows}[open_subscriber.id].profit_cents is None

            s.add(SubscriberFinalDiscrepancy(
                offer_id=subscriber.id, membership_event_id=9991, user_tg_id=11,
                kind="late_event", status="open",
            ))
            s.flush()
            blocked_rows = economics_from_global_snapshot(
                s, snapshot, include_open_subscriber_forecast=True,
                quantity_snapshot=all_sources_snapshot,
            )
            assert {row.offer_id: row for row in blocked_rows}[subscriber.id].status == "blocked"
            assert economics_for_offer(s, subscriber).profit_cents is None
            s.query(SubscriberFinalDiscrepancy).delete()
            s.flush()

            # A change is explicit, audited privately and reprices only customer revenue.
            assert set_customer_rate_tx(
                s, requests, actor_tg_id=999, rate_cents=200,
                expected_old_rate_cents=150,
            )
            s.flush()
            assert economics_for_offer(s, requests, excluded_worker_tg_ids=[999]).profit_cents == 480
            assert len(s.scalars(select(OfferCustomerRateRevision)).all()) == 1
            try:
                set_customer_rate_tx(
                    s, requests, actor_tg_id=999, rate_cents=250,
                    expected_old_rate_cents=150,
                )
            except ValueError:
                pass
            else:
                raise AssertionError("Stale owner form overwrote the price")
            s.commit()

            with patch.object(app, "session", Session), patch.object(app.CFG, "ADMIN_IDS", [999]):
                for stats_page in ("overview", "days", "offers"):
                    my_view = app._build_worker_my_stats_view_sync(
                        admin.id, page=stats_page, list_page=0,
                        old_total_leads=None, owner_view=True)
                    assert "по цене заказчика" in my_view["fallback_html"]
                    assert my_view["total_leads"] == 1
                private_card = app._build_admin_offer_detail_view(
                    requests.id, viewer_tg_id=999, allow_private_owner_data=True,
                )
                delegated_card = app._build_admin_offer_detail_view(
                    requests.id, viewer_tg_id=101, allow_private_owner_data=True,
                )
                group_card = app._build_admin_offer_detail_view(
                    requests.id, viewer_tg_id=999, allow_private_owner_data=False,
                )
                assert "Цена заказчика" in private_card[0]
                assert "Прибыль:" in private_card[0]
                assert "Цена заказчика" not in delegated_card[0]
                assert "Цена заказчика" not in group_card[0]
                assert len(private_card[0]) <= 4096
                owner_view = app._build_global_statistics_view_sync(
                    page="economics", scope="all", offset=0, list_page=0,
                    force_quality_refresh=False, owner_view=True,
                )
                owner_overview = app._build_global_statistics_view_sync(
                    page="overview", scope="all", offset=0, list_page=0,
                    force_quality_refresh=False, owner_view=True,
                )
                delegated_view = app._build_global_statistics_view_sync(
                    page="economics", scope="all", offset=0, list_page=0,
                    force_quality_refresh=False, owner_view=False,
                )
                assert owner_view["page"] == "economics"
                assert "Прибыль" in owner_view["fallback_html"]
                assert "Прибыль по рассчитанным проектам" in owner_overview["fallback_html"]
                assert "без цены: 1" in owner_overview["fallback_html"]
                assert "открытые подписные: 1" in owner_overview["fallback_html"]
                assert delegated_view["page"] == "overview"
                assert "Цена заказчика" not in delegated_view["fallback_html"]

                wizard = _State({"billing_basis": "join_request"}, app.CreateOffer.worker_price)
                worker_input = _Message(999, "1.00")
                asyncio.run(app.adm_set_worker_price(worker_input, wizard))
                assert wizard.current_state == app.CreateOffer.customer_price
                assert "Цена заказчика" in worker_input.rendered[-1]
                customer_input = _Message(999, "1.50")
                asyncio.run(app.adm_set_offer_customer_price(customer_input, wizard))
                assert wizard.current_state == app.CreateOffer.desc
                assert wizard.data["customer_price"] == "1.50"
                awaitable_preview = _State({
                    **wizard.data, "title": "Тест", "channel": -1001,
                    "description": "Описание", "lead_notification_action": "notify",
                }, app.CreateOffer.preview)
                owner_message = _Message(999)
                asyncio.run(app._show_offer_preview(
                    owner_message, awaitable_preview, viewer_tg_id=999,
                    private_chat=True,
                ))
                delegated_message = _Message(101)
                asyncio.run(app._show_offer_preview(
                    delegated_message, awaitable_preview, viewer_tg_id=101,
                    private_chat=True,
                ))
                assert "Цена заказчика" in owner_message.rendered[-1]
                assert "Цена заказчика" not in delegated_message.rendered[-1]

            # A delegated draft cannot be scheduled or activated without approval.
            requests.is_open = False
            open_subscriber.is_open = False
            pending = Offer(
                title="Черновик тимлида", channel_id=-1004, price_uah=100,
                description="", is_open=False, auto_start_queued=True,
                owner_approval_pending=True, auto_start_queued_at=now,
                start_at=now,
            )
            s.add(pending)
            s.commit()
            with patch.object(app, "session", Session):
                with Session.begin() as scheduling:
                    assert app._schedule_next_queued_offer_tx(
                        scheduling, trigger_offer_id=None, stopped_at=now,
                    ) is None
                assert app._activate_due_queued_offer_sync(
                    pending.id, None, now_utc=now,
                )["status"] == "owner_approval_pending"
                with Session.begin() as approval:
                    draft = approval.get(Offer, pending.id)
                    draft.customer_rate_cents = 150
                    draft.owner_approval_pending = False
                    scheduled = app._schedule_next_queued_offer_tx(
                        approval, trigger_offer_id=None, stopped_at=now,
                    )
                    assert scheduled["offer_id"] == pending.id

            # Match production's autoflush=False: owner approval itself must
            # persist the due time before committing, even without an active offer.
            with Session.begin() as setup:
                previous = setup.get(Offer, pending.id)
                previous.auto_start_queued = False
                previous.auto_start_due_at = None
                no_active_draft = Offer(
                    title="Черновик без активного оффера", channel_id=-1005,
                    price_uah=100, customer_rate_cents=150, description="",
                    is_open=False, auto_start_queued=True,
                    owner_approval_pending=True, auto_start_queued_at=now,
                    start_at=now,
                )
                setup.add(no_active_draft)
                setup.flush()
                no_active_id = int(no_active_draft.id)
            NoAutoflushSession = sessionmaker(
                bind=engine, autoflush=False, expire_on_commit=False,
            )
            with (
                patch.object(app, "session", NoAutoflushSession),
                patch.object(db, "SessionLocal", NoAutoflushSession),
                patch.object(app.CFG, "ADMIN_IDS", [999]),
                patch.object(app, "edit_panel", new_callable=AsyncMock) as edit_panel,
            ):
                approval_callback = _Callback(999, f"adm_customer_approve:{no_active_id}")
                asyncio.run(app.adm_customer_approve(approval_callback))
                edit_panel.assert_awaited_once()
                with NoAutoflushSession() as verified:
                    released = verified.get(Offer, no_active_id)
                    assert released.owner_approval_pending is False
                    assert released.auto_start_due_at is not None
                    assert released.auto_start_queued is True

        owner_keyboard = app._global_stats_keyboard(
            "economics", "all", 0, show_owner_economics=True,
        )
        delegated_keyboard = app._global_stats_keyboard(
            "overview", "all", 0, show_owner_economics=False,
        )
        assert "adm_global:economics" in str(owner_keyboard)
        assert "adm_global:economics" not in str(delegated_keyboard)
        economy_view = app._global_stats_economics_content(
            rows, "За всё время", "Обновлено", list_page=0, total_pages=1,
        )
        assert "Прибыль по рассчитанным проектам" in economy_view[1]
        blocked_only = {**economics_totals(rows), "unpriced": 0, "forecast": 0, "blocked": 1}
        assert app._owner_economics_profit_label(blocked_only) == "Прибыль по рассчитанным проектам"
        assert "проверка финала: 1" in app._owner_economics_exclusions(blocked_only)
        engine.dispose()
    print("OK: owner economics, migration, privacy and billable-unit formulas passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
