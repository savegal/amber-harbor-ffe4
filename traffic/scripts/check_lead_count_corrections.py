from __future__ import annotations

import asyncio
import json
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from tempfile import TemporaryDirectory

from sqlalchemy import create_engine, event, func, select
from sqlalchemy.orm import sessionmaker

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))
os.environ["DATABASE_URL"] = "sqlite:///:memory:"
os.environ["APP_ENV"] = "development"
os.environ.setdefault("BOT_TOKEN", "123456:TESTTOKEN")

from db import (
    AdminAuditLog,
    Base,
    FinancialAdjustment,
    LeadCountCalculationRevision,
    Offer,
    OfferWorkerFinal,
    OfferWorkerFinalLead,
    OfferWorkerLinkLeadCorrection,
    OfferWorkerLinkLeadOverride,
    OfferWorkerLinkLeadProjection,
    OfferWorkerLinkLeadSource,
    OfferWorkerRateOverride,
    Payment,
    PaymentItem,
    PaymentProjectClaim,
    Worker,
    WorkerNotification,
    WorkerOfferLink,
)
from lead_count_corrections import (
    LeadCountCorrectionError,
    acquire_worker_financial_lock_tx,
    apply_correction_tx,
    build_preview,
    canonical_link_key,
    get_calculation_revision,
    load_pair_snapshot,
    pair_finance_blocker,
    parse_accepted_count,
)
from stats_service import (
    _worker_period_snapshots_sql,
    admin_global_snapshot_from_ledger,
    build_admin_global_ledger,
    build_worker_analytics_ledger,
    build_worker_offer_stats_rows,
    build_worker_total_snapshot,
    get_effective_offer_total_leads,
    get_effective_pricing_by_pair,
    get_worker_effective_pricing_by_offer,
    worker_snapshot_from_ledger,
)


def _expect_error(code: str, callback) -> LeadCountCorrectionError:
    try:
        callback()
    except LeadCountCorrectionError as exc:
        assert exc.code == code, f"expected {code}, got {exc.code}: {exc}"
        return exc
    raise AssertionError(f"expected LeadCountCorrectionError({code})")


class _FakeState:
    def __init__(self):
        self.data: dict[str, object] = {}
        self.cleared = False

    async def get_data(self):
        return dict(self.data)

    async def clear(self):
        self.data.clear()
        self.cleared = True


class _FakeCallback:
    def __init__(self, data: str):
        self.data = data
        self.from_user = SimpleNamespace(
            id=999,
            username="owner",
            full_name="Owner",
        )
        self.message = SimpleNamespace(message_id=10, chat=SimpleNamespace(id=999))
        self.bot = SimpleNamespace()
        self.answers: list[tuple[str | None, bool]] = []

    async def answer(self, text=None, *, show_alert=False, **_kwargs):
        self.answers.append((text, bool(show_alert)))


def _add_closed_pair(
    s,
    *,
    worker: Worker,
    title: str,
    channel_id: int,
    groups: list[tuple[str, str, int, int, datetime]],
) -> tuple[Offer, list[WorkerOfferLink]]:
    """Create a complete immutable final where each group is URL/count/rate/time."""
    offer = Offer(
        title=title,
        channel_id=channel_id,
        price_uah=100,
        description="test",
        is_open=False,
        auto_start_queued=False,
        payment_enabled=True,
        payment_enabled_at=datetime.now(timezone.utc) - timedelta(days=2),
        start_at=datetime.now(timezone.utc) - timedelta(days=5),
        stop_at=datetime.now(timezone.utc) - timedelta(hours=1),
    )
    s.add(offer)
    s.flush()
    links: list[WorkerOfferLink] = []
    source_id = int(offer.id) * 10_000_000
    total_count = 0
    total_amount = 0
    for link_index, (url, code, count, rate, event_at) in enumerate(groups, start=1):
        link = WorkerOfferLink(
            worker_id=int(worker.id),
            offer_id=int(offer.id),
            invite_link=url,
            invite_code=code,
            link_name=f"Посилання {link_index}",
            is_active=link_index % 2 == 1,
        )
        s.add(link)
        links.append(link)
        for offset in range(int(count)):
            source_id += 1
            s.add(OfferWorkerFinalLead(
                offer_id=int(offer.id),
                worker_id=int(worker.id),
                source_lead_id=source_id,
                user_tg_id=source_id + 50_000_000,
                invited_by_link=url,
                language_code="uk",
                worker_price_uah=int(rate),
                created_at=event_at + timedelta(microseconds=offset % 10),
            ))
        total_count += int(count)
        total_amount += int(count) * int(rate)
    final = OfferWorkerFinal(
        offer_id=int(offer.id),
        worker_id=int(worker.id),
        raw_leads=total_count,
        final_earned_cents=total_amount,
        snapshot_complete=True,
        created_at=offer.stop_at,
    )
    s.add(final)
    s.flush()
    return offer, links


def _apply_and_commit(s, offer_id: int, worker_id: int, key: str, count: int, operation: str):
    result = apply_correction_tx(
        s,
        offer_id=offer_id,
        worker_id=worker_id,
        key_or_prefix=key,
        accepted_count=count,
        operation_key=operation,
        admin_tg_id=999,
        admin_username="owner",
        admin_name="Owner",
        reason_code="bad_audience",
        comment="Перевірено в Telegram",
    )
    s.commit()
    return result


def main() -> int:
    assert canonical_link_key("https://t.me/+SameCode") == canonical_link_key(
        "https://t.me/joinchat/SameCode"
    )
    assert canonical_link_key("tg://join?invite=SameCode") == canonical_link_key(
        "https://t.me/+SameCode"
    )
    assert parse_accepted_count("2 000", baseline_count=2050) == 2000
    for invalid in ("", "-1", "+1", "2.5", "01", "2 00", "9" * 30):
        _expect_error("invalid_count" if invalid != "9" * 30 else "count_too_large", lambda value=invalid: parse_accepted_count(value, baseline_count=2050))
    _expect_error("above_baseline", lambda: parse_accepted_count("2051", baseline_count=2050))

    with TemporaryDirectory(ignore_cleanup_errors=True) as tmp_dir:
        db_path = Path(tmp_dir) / "lead-count.sqlite3"
        engine = create_engine(
            f"sqlite:///{db_path}",
            future=True,
            connect_args={"check_same_thread": False, "timeout": 10},
        )

        @event.listens_for(engine, "connect")
        def _sqlite_setup(dbapi_connection, _connection_record):
            cursor = dbapi_connection.cursor()
            cursor.execute("PRAGMA foreign_keys=ON")
            cursor.execute("PRAGMA journal_mode=WAL")
            cursor.execute("PRAGMA busy_timeout=10000")
            cursor.close()

        Session = sessionmaker(
            bind=engine,
            autoflush=False,
            autocommit=False,
            expire_on_commit=False,
        )
        Base.metadata.create_all(engine)
        now = datetime.now(timezone.utc).replace(microsecond=0)

        with Session() as s:
            s.add(LeadCountCalculationRevision(id=1, revision=0))
            worker = Worker(
                tg_id=7001,
                username="correction_worker",
                display_name="Correction Worker",
                is_approved=True,
            )
            other_worker = Worker(
                tg_id=7002,
                username="other_worker",
                display_name="Other Worker",
                is_approved=True,
            )
            owner = Worker(
                tg_id=999,
                username="owner",
                display_name="Owner",
                is_approved=True,
            )
            s.add_all([worker, other_worker, owner])
            s.flush()
            main_offer, main_links = _add_closed_pair(
                s,
                worker=worker,
                title="2050 to 2000",
                channel_id=-1007001,
                groups=[
                    ("https://t.me/+MainCode", "MainCode", 1000, 100, now - timedelta(days=2)),
                    ("https://t.me/joinchat/MainCode", "MainCode", 1050, 100, now - timedelta(hours=2)),
                ],
            )
            other_offer, _ = _add_closed_pair(
                s,
                worker=other_worker,
                title="Other project",
                channel_id=-1007002,
                groups=[("https://t.me/+OtherCode", "OtherCode", 3, 100, now - timedelta(hours=3))],
            )
            s.commit()
            worker_id = int(worker.id)
            offer_id = int(main_offer.id)
            other_offer_id = int(other_offer.id)

        # Before commit neither the override nor its epoch may leak to another process.
        with Session() as writer:
            pair = load_pair_snapshot(writer, offer_id, worker_id)
            main_link = next(item for item in pair.links if item.baseline_count == 2050)
            pending = apply_correction_tx(
                writer,
                offer_id=offer_id,
                worker_id=worker_id,
                key_or_prefix=main_link.link_key,
                accepted_count=2000,
                operation_key="rollback-before-commit",
                admin_tg_id=999,
                reason_code="bad_audience",
            )
            assert pending.override is not None
            assert get_calculation_revision(writer) == 1
            with Session() as observer:
                assert get_calculation_revision(observer) == 0
                assert observer.scalar(select(func.count(OfferWorkerLinkLeadOverride.id))) == 0
            writer.rollback()
        with Session() as s:
            assert get_calculation_revision(s) == 0
            assert s.scalar(select(func.count(OfferWorkerLinkLeadCorrection.id))) == 0

        with Session() as s:
            pair = load_pair_snapshot(s, offer_id, worker_id)
            main_link = next(item for item in pair.links if item.baseline_count == 2050)
            result = _apply_and_commit(
                s, offer_id, worker_id, main_link.link_key, 2000, "main-2050-2000"
            )
            assert result.override is not None and result.override.revision == 1
            assert get_calculation_revision(s) == 1

            pair = load_pair_snapshot(s, offer_id, worker_id)
            assert pair.baseline_count == 2050 and pair.accepted_count == 2000
            assert pair.baseline_amount_cents == 205_000
            assert pair.accepted_amount_cents == 200_000
            assert get_effective_offer_total_leads(s, offer_id) == 2000
            pricing = get_effective_pricing_by_pair(s, [offer_id])[(worker_id, offer_id)]
            assert pricing["leads"] == 2000 and pricing["amount_cents"] == 200_000
            by_offer = get_worker_effective_pricing_by_offer(s, worker_id, [offer_id])
            assert by_offer[offer_id]["leads"] == 2000
            worker_rows = {int(row["offer_id"]): row for row in build_worker_offer_stats_rows(s, worker_id)}
            assert worker_rows[offer_id]["lead_count"] == 2000
            total = build_worker_total_snapshot(s, worker_id)
            assert total["lead_count"] == 2000 and total["lead_earned_cents"] == 200_000
            global_snapshot = admin_global_snapshot_from_ledger(build_admin_global_ledger(s))
            assert next(
                row for row in global_snapshot["project_rows"]
                if row["offer_id"] == offer_id
            )["calculated_leads"] == 2000

            # A partial time window is approximate, while the full corrected total is exact.
            windows = {
                "partial": (now - timedelta(hours=12), now + timedelta(hours=1)),
                "all": (now - timedelta(days=10), now + timedelta(hours=1)),
            }
            sql_periods = _worker_period_snapshots_sql(s, worker_id, windows)
            ledger = build_worker_analytics_ledger(s, worker_id)
            python_periods = {
                name: worker_snapshot_from_ledger(ledger, start_utc=start, end_utc=end)
                for name, (start, end) in windows.items()
            }
            for name in windows:
                assert sql_periods[name]["lead_count"] == python_periods[name]["lead_count"]
                assert sql_periods[name]["lead_earned_cents"] == python_periods[name]["lead_earned_cents"]
                assert sql_periods[name]["period_exact"] == python_periods[name]["period_exact"]
            assert sql_periods["partial"]["period_exact"] is False
            assert sql_periods["all"]["period_exact"] is True

            # Idempotent retry does not create history or advance the shared epoch.
            retry = apply_correction_tx(
                s,
                offer_id=offer_id,
                worker_id=worker_id,
                key_or_prefix=main_link.link_key,
                accepted_count=2000,
                operation_key="main-2050-2000",
                admin_tg_id=999,
                reason_code="bad_audience",
            )
            assert retry.idempotent is True
            s.commit()
            assert get_calculation_revision(s) == 1
            assert s.scalar(select(func.count(OfferWorkerLinkLeadCorrection.id))) == 1

            _expect_error(
                "no_change",
                lambda: build_preview(s, offer_id, worker_id, main_link.link_key, 2000),
            )

            # The correction's saved rate is historical. A newer pair rate is authoritative.
            s.add(OfferWorkerRateOverride(
                offer_id=offer_id,
                worker_id=worker_id,
                rate_uah=150,
                updated_by_admin_id=999,
            ))
            s.commit()
            pricing = get_effective_pricing_by_pair(s, [offer_id])[(worker_id, offer_id)]
            assert pricing["leads"] == 2000 and pricing["amount_cents"] == 300_000
            pair = load_pair_snapshot(s, offer_id, worker_id)
            main_link = next(item for item in pair.links if item.baseline_count == 2050)
            restored = _apply_and_commit(
                s, offer_id, worker_id, main_link.link_key, 2050, "main-restore"
            )
            assert restored.preview is not None
            pricing = get_effective_pricing_by_pair(s, [offer_id])[(worker_id, offer_id)]
            assert pricing["leads"] == 2050 and pricing["amount_cents"] == 307_500
            assert build_worker_total_snapshot(s, worker_id)["lead_count"] == 2050
            assert s.scalar(select(func.count(OfferWorkerLinkLeadProjection.id))) > 0

            # A check for another project never blocks this pair.
            foreign_payment = Payment(
                worker_id=worker_id,
                usdt_trc20="",
                payout_network="trc20",
                amount_uah=300,
                status="pending",
            )
            s.add(foreign_payment)
            s.flush()
            s.add(PaymentItem(
                payment_id=int(foreign_payment.id),
                offer_id=other_offer_id,
                leads_count=3,
                price_uah=100,
                subtotal_uah=300,
            ))
            s.commit()
            assert pair_finance_blocker(s, offer_id, worker_id).state == "clear"

            # Any pending/paid project item blocks, including partial and zero-value checks.
            project_payment = Payment(
                worker_id=worker_id,
                usdt_trc20="",
                payout_network="trc20",
                amount_uah=1,
                status="pending",
            )
            s.add(project_payment)
            s.flush()
            s.add(PaymentItem(
                payment_id=int(project_payment.id),
                offer_id=offer_id,
                leads_count=0,
                price_uah=0,
                subtotal_uah=0,
            ))
            s.commit()
            assert pair_finance_blocker(s, offer_id, worker_id).state == "pending"
            project_payment.status = "declined"
            s.add(project_payment)
            s.commit()
            assert pair_finance_blocker(s, offer_id, worker_id).state == "clear"
            project_payment.status = "paid"
            project_payment.amount_uah = 0
            s.add(project_payment)
            s.commit()
            assert pair_finance_blocker(s, offer_id, worker_id).state == "paid"
            project_payment.status = "declined"
            s.add(project_payment)
            s.commit()

            independent_adjustment = FinancialAdjustment(
                worker_id=worker_id,
                offer_id=offer_id,
                kind="accounting_correction",
                note="Independent accounting row",
                amount_uah=50,
                taken=0,
            )
            s.add(independent_adjustment)
            s.commit()
            assert pair_finance_blocker(s, offer_id, worker_id).state == "clear"

            # A settled/source payment attached to a project adjustment is a
            # financial fixation even when that payment's own item is for a
            # different project.
            independent_adjustment.taken = 1
            independent_adjustment.source_payment_id = int(foreign_payment.id)
            foreign_payment.status = "pending"
            s.add_all([independent_adjustment, foreign_payment])
            s.commit()
            assert pair_finance_blocker(s, offer_id, worker_id).state == "pending"
            foreign_payment.status = "paid"
            s.add(foreign_payment)
            s.commit()
            assert pair_finance_blocker(s, offer_id, worker_id).state == "paid"
            foreign_payment.status = "declined"
            independent_adjustment.taken = 0
            independent_adjustment.source_payment_id = None
            s.add_all([independent_adjustment, foreign_payment])
            s.commit()
            assert pair_finance_blocker(s, offer_id, worker_id).state == "clear"

        # Separate links remain independent: changing one never rewrites the other.
        with Session() as s:
            worker = s.get(Worker, worker_id)
            multi_offer, _ = _add_closed_pair(
                s,
                worker=worker,
                title="Two separate links",
                channel_id=-1007007,
                groups=[
                    ("https://t.me/+MultiOne", "MultiOne", 2, 100, now - timedelta(hours=3)),
                    ("https://t.me/+MultiTwo", "MultiTwo", 3, 200, now - timedelta(hours=2)),
                ],
            )
            s.commit()
            multi_offer_id = int(multi_offer.id)
            multi_pair = load_pair_snapshot(s, multi_offer_id, worker_id)
            first_link = next(item for item in multi_pair.links if item.baseline_count == 2)
            _apply_and_commit(
                s, multi_offer_id, worker_id, first_link.link_key, 1, "multi-first-link"
            )
            multi_pair = load_pair_snapshot(s, multi_offer_id, worker_id)
            assert sorted(item.accepted_count for item in multi_pair.links) == [1, 3]
            assert multi_pair.accepted_count == 4
            assert multi_pair.accepted_amount_cents == 700

        # Mixed-rate link is blocked until a final pair rate is selected.
        with Session() as s:
            worker = s.get(Worker, worker_id)
            mixed_offer, _ = _add_closed_pair(
                s,
                worker=worker,
                title="Mixed rate",
                channel_id=-1007003,
                groups=[
                    ("https://t.me/+MixedCode", "MixedCode", 1, 100, now - timedelta(hours=5)),
                    ("tg://join?invite=MixedCode", "MixedCode", 1, 200, now - timedelta(hours=4)),
                ],
            )
            s.commit()
            mixed_offer_id = int(mixed_offer.id)
            mixed_link = load_pair_snapshot(s, mixed_offer_id, worker_id).links[0]
            _expect_error(
                "mixed_rate",
                lambda: build_preview(s, mixed_offer_id, worker_id, mixed_link.link_key, 1),
            )
            s.add(OfferWorkerRateOverride(
                offer_id=mixed_offer_id,
                worker_id=worker_id,
                rate_uah=175,
                updated_by_admin_id=999,
            ))
            s.commit()
            preview = build_preview(s, mixed_offer_id, worker_id, mixed_link.link_key, 1)
            assert preview.new_pair_amount_cents == 175
            _apply_and_commit(
                s,
                mixed_offer_id,
                worker_id,
                mixed_link.link_key,
                0,
                "mixed-to-zero",
            )
            zero_snapshot = _worker_period_snapshots_sql(
                s,
                worker_id,
                {"mixed_partial": (now - timedelta(hours=5), now - timedelta(hours=4, minutes=30))},
            )["mixed_partial"]
            assert zero_snapshot["lead_count"] == 0
            assert zero_snapshot["period_exact"] is True

        # Race 1: payment commits first; a correction on another connection must wait and fail.
        with Session() as s:
            worker = s.get(Worker, worker_id)
            race_offer, _ = _add_closed_pair(
                s,
                worker=worker,
                title="Payment wins race",
                channel_id=-1007004,
                groups=[("https://t.me/+RacePayment", "RacePayment", 4, 100, now - timedelta(hours=2))],
            )
            s.commit()
            race_offer_id = int(race_offer.id)
            race_key = load_pair_snapshot(s, race_offer_id, worker_id).links[0].link_key

        payment_has_lock = threading.Event()
        release_payment = threading.Event()

        def payment_first():
            with Session() as s:
                acquire_worker_financial_lock_tx(s, worker_id=worker_id, offer_ids=(race_offer_id,))
                payment = Payment(
                    worker_id=worker_id,
                    usdt_trc20="",
                    payout_network="trc20",
                    amount_uah=400,
                    status="pending",
                )
                s.add(payment)
                s.flush()
                s.add(PaymentItem(
                    payment_id=int(payment.id), offer_id=race_offer_id,
                    leads_count=4, price_uah=100, subtotal_uah=400,
                ))
                payment_has_lock.set()
                assert release_payment.wait(5)
                s.commit()

        def correction_after_payment() -> str:
            with Session() as s:
                try:
                    apply_correction_tx(
                        s,
                        offer_id=race_offer_id,
                        worker_id=worker_id,
                        key_or_prefix=race_key,
                        accepted_count=3,
                        operation_key="race-payment-first",
                        admin_tg_id=999,
                        reason_code="bad_audience",
                    )
                    s.commit()
                    return "unexpected-success"
                except LeadCountCorrectionError as exc:
                    s.rollback()
                    return exc.code

        with ThreadPoolExecutor(max_workers=2) as pool:
            payment_future = pool.submit(payment_first)
            assert payment_has_lock.wait(5)
            correction_future = pool.submit(correction_after_payment)
            time.sleep(0.15)
            assert not correction_future.done(), "correction did not wait for the payment lock"
            release_payment.set()
            payment_future.result(timeout=10)
            assert correction_future.result(timeout=10) == "payment_pending"

        # Race 2: correction commits first; payment sees the corrected amount after waiting.
        with Session() as s:
            worker = s.get(Worker, worker_id)
            race_offer_2, _ = _add_closed_pair(
                s,
                worker=worker,
                title="Correction wins race",
                channel_id=-1007005,
                groups=[("https://t.me/+RaceCorrection", "RaceCorrection", 4, 100, now - timedelta(minutes=30))],
            )
            s.commit()
            race_offer_2_id = int(race_offer_2.id)
            race_key_2 = load_pair_snapshot(s, race_offer_2_id, worker_id).links[0].link_key

        correction_has_lock = threading.Event()
        release_correction = threading.Event()

        def correction_first():
            with Session() as s:
                apply_correction_tx(
                    s,
                    offer_id=race_offer_2_id,
                    worker_id=worker_id,
                    key_or_prefix=race_key_2,
                    accepted_count=3,
                    operation_key="race-correction-first",
                    admin_tg_id=999,
                    reason_code="bad_audience",
                )
                correction_has_lock.set()
                assert release_correction.wait(5)
                s.commit()

        def payment_after_correction() -> tuple[int, int]:
            with Session() as s:
                acquire_worker_financial_lock_tx(s, worker_id=worker_id, offer_ids=(race_offer_2_id,))
                pricing = get_worker_effective_pricing_by_offer(
                    s, worker_id, [race_offer_2_id]
                )[race_offer_2_id]
                payment = Payment(
                    worker_id=worker_id,
                    usdt_trc20="",
                    payout_network="trc20",
                    amount_uah=int(pricing["amount_cents"]),
                    status="pending",
                )
                s.add(payment)
                s.flush()
                s.add(PaymentItem(
                    payment_id=int(payment.id), offer_id=race_offer_2_id,
                    leads_count=int(pricing["leads"]), price_uah=100,
                    subtotal_uah=int(pricing["amount_cents"]),
                ))
                s.commit()
                return int(pricing["leads"]), int(pricing["amount_cents"])

        with ThreadPoolExecutor(max_workers=2) as pool:
            correction_future = pool.submit(correction_first)
            assert correction_has_lock.wait(5)
            payment_future = pool.submit(payment_after_correction)
            time.sleep(0.15)
            assert not payment_future.done(), "payment did not wait for the correction lock"
            release_correction.set()
            correction_future.result(timeout=10)
            assert payment_future.result(timeout=10) == (3, 300)

        with Session() as s:
            # The fourth original timestamp receives zero accepted events in
            # the 4 -> 3 largest-remainder projection. It is still a partial
            # slice of a changed link and must never be labelled exact.
            zero_allocation_at = now - timedelta(minutes=30) + timedelta(microseconds=3)
            zero_window = {
                "zero_allocated_slice": (
                    zero_allocation_at,
                    zero_allocation_at + timedelta(microseconds=1),
                )
            }
            sql_zero = _worker_period_snapshots_sql(s, worker_id, zero_window)[
                "zero_allocated_slice"
            ]
            python_zero = worker_snapshot_from_ledger(
                build_worker_analytics_ledger(s, worker_id),
                start_utc=zero_window["zero_allocated_slice"][0],
                end_utc=zero_window["zero_allocated_slice"][1],
            )
            assert sql_zero["lead_count"] == python_zero["lead_count"] == 0
            assert sql_zero["period_exact"] is False
            assert python_zero["period_exact"] is False

        # Exercise the real Telegram handler with a stubbed callback/message.
        # This verifies the one-use confirmation, audit and durable outbox in
        # the same transaction without touching the configured application DB.
        import app as bot_app
        from config import CFG
        from teamlead_access import required_permission_for_callback, required_permission_for_state

        with Session() as s:
            balance_before_review = bot_app._calculate_worker_balance(s, worker_id)
            main_pair = load_pair_snapshot(s, offer_id, worker_id)
            main_link = next(item for item in main_pair.links if item.baseline_count == 2050)
            _apply_and_commit(
                s,
                offer_id,
                worker_id,
                main_link.link_key,
                2000,
                "acceptance-2050-2000",
            )
            balance_after_review = bot_app._calculate_worker_balance(s, worker_id)
            assert balance_before_review - balance_after_review == 50 * 150
            payment_preview, payment_error = bot_app._build_admin_worker_manual_paid_snapshot(
                s, worker_id, offer_id
            )
            assert payment_error is None and payment_preview is not None
            assert payment_preview["leads"] == 2000
            assert payment_preview["project_full_cents"] == 300_000
            assert get_effective_offer_total_leads(s, offer_id) == 2000

        with Session() as s:
            worker = s.get(Worker, worker_id)
            ui_offer, _ = _add_closed_pair(
                s,
                worker=worker,
                title="UI correction",
                channel_id=-1007006,
                groups=[("https://t.me/+UiCorrection", "UiCorrection", 3, 125, now - timedelta(hours=1))],
            )
            s.commit()
            ui_offer_id = int(ui_offer.id)
            pair = load_pair_snapshot(s, ui_offer_id, worker_id)
            ui_link = pair.links[0]
            preview = build_preview(s, ui_offer_id, worker_id, ui_link.link_key, 2)
            reason_code = "review_clarification"
            comment = "Ручна перевірка"
            payload = bot_app._lead_count_preview_payload_tx(
                s,
                preview,
                reason_code=reason_code,
                comment=comment,
            )
            token = bot_app._issue_admin_action_confirmation_tx(
                s,
                action_kind="lead_count_correction",
                admin_tg_id=999,
                subject_key=bot_app._lead_count_subject(
                    ui_offer_id, worker_id, ui_link.link_key
                ),
                snapshot_hash=bot_app._confirmation_hash(payload),
                context={
                    "offer_id": ui_offer_id,
                    "worker_id": worker_id,
                    "link_key": ui_link.link_key,
                    "new_count": 2,
                    "reason_code": reason_code,
                    "comment": comment,
                },
            )
            list_text, list_markup, _pair, _page = bot_app._lead_count_list_view_tx(
                s, ui_offer_id, worker_id, 0
            )
            card_text, card_markup, _pair, _item = bot_app._lead_count_card_view_tx(
                s, ui_offer_id, worker_id, ui_link.link_key_prefix
            )
            assert "Корректировка заявок" in list_text
            assert "Изначально" in card_text and "После проверки" in card_text
            for markup in (list_markup, card_markup):
                for row in markup.inline_keyboard:
                    for button in row:
                        callback_data = str(button.callback_data or "")
                        assert len(callback_data.encode("utf-8")) <= 64, callback_data
            s.commit()

        assert required_permission_for_callback(
            f"lcap:{ui_offer_id}:{worker_id}:{token}"
        ) == "offers.leads_adjust"
        assert required_permission_for_state(
            "AdminLeadCountCorrectionFlow:count"
        ) == "offers.leads_adjust"

        original_session = bot_app.session
        original_edit_panel = bot_app.edit_panel
        original_deliver = bot_app._deliver_worker_notification
        original_admin_ids = list(CFG.ADMIN_IDS)
        rendered: list[str] = []

        async def _fake_edit_panel(_bot, _worker, text, _markup, **_kwargs):
            rendered.append(str(text))

        async def _fake_deliver(_notification_id, **_kwargs):
            return True

        callback = _FakeCallback(f"lcap:{ui_offer_id}:{worker_id}:{token}")
        state = _FakeState()
        try:
            bot_app.session = Session
            bot_app.edit_panel = _fake_edit_panel
            bot_app._deliver_worker_notification = _fake_deliver
            CFG.ADMIN_IDS = [999]
            asyncio.run(bot_app.lead_count_correction_apply(callback, state))
        finally:
            bot_app.session = original_session
            bot_app.edit_panel = original_edit_panel
            bot_app._deliver_worker_notification = original_deliver
            CFG.ADMIN_IDS = original_admin_ids

        assert state.cleared
        assert callback.answers and callback.answers[-1][0] == "Корректировка применена"
        assert rendered and "Корректировка сохранена" in rendered[-1]
        with Session() as s:
            ui_override = s.scalar(select(OfferWorkerLinkLeadOverride).where(
                OfferWorkerLinkLeadOverride.offer_id == ui_offer_id,
                OfferWorkerLinkLeadOverride.worker_id == worker_id,
            ))
            assert ui_override is not None and int(ui_override.accepted_count) == 2
            ui_audit = s.scalar(select(AdminAuditLog).where(
                AdminAuditLog.action_key == "offer_link_leads_corrected",
                AdminAuditLog.target_id == str(worker_id),
            ))
            assert ui_audit is not None
            assert json.loads(ui_audit.details_json)["amount"] == (
                bot_app._fmt_signed_cents_text(-125) + " руб."
            )
            ui_notice = s.scalar(select(WorkerNotification).where(
                WorkerNotification.worker_id == worker_id,
                WorkerNotification.category.like(
                    f"lead_count_corrected:{ui_offer_id}:{worker_id}:%"
                ),
            ))
            assert ui_notice is not None and ui_notice.status == "pending"
            frozen_count_before = int(s.scalar(select(func.count(OfferWorkerFinalLead.id)).where(
                OfferWorkerFinalLead.offer_id == ui_offer_id
            )) or 0)
            assert bot_app._freeze_offer_worker_finals(s, ui_offer_id) == {worker_id: 3}
            assert int(s.scalar(select(func.count(OfferWorkerFinalLead.id)).where(
                OfferWorkerFinalLead.offer_id == ui_offer_id
            )) or 0) == frozen_count_before
            s.rollback()

        # Current state cascades with a deleted project; immutable text history remains.
        with Session() as s:
            history_before = int(s.scalar(
                select(func.count(OfferWorkerLinkLeadCorrection.id))
                .where(OfferWorkerLinkLeadCorrection.offer_id == race_offer_2_id)
            ) or 0)
            assert history_before == 1
            race_offer = s.get(Offer, race_offer_2_id)
            s.delete(race_offer)
            s.commit()
            assert s.scalar(select(func.count(OfferWorkerLinkLeadOverride.id)).where(
                OfferWorkerLinkLeadOverride.offer_id == race_offer_2_id
            )) == 0
            assert s.scalar(select(func.count(OfferWorkerLinkLeadSource.id)).where(
                OfferWorkerLinkLeadSource.offer_id == race_offer_2_id
            )) == 0
            assert s.scalar(select(func.count(OfferWorkerLinkLeadProjection.id)).where(
                OfferWorkerLinkLeadProjection.offer_id == race_offer_2_id
            )) == 0
            assert s.scalar(select(func.count(OfferWorkerLinkLeadCorrection.id)).where(
                OfferWorkerLinkLeadCorrection.offer_id == race_offer_2_id
            )) == history_before

        engine.dispose()

    print("OK: lead-count correction service, projections, finance locks and calculations passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
