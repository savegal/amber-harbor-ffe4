"""Regression checks for language quality stats, thresholds and cooldown."""
from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from sqlalchemy import create_engine, inspect
from sqlalchemy.orm import sessionmaker

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app  # noqa: E402
from db import (  # noqa: E402
    Base,
    Lead,
    Offer,
    OfferWorkerFinal,
    OfferWorkerFinalLead,
    TrafficQualityAlert,
    TrafficQualityAlertDelivery,
    Worker,
    WorkerOfferLink,
)
from traffic_quality import (  # noqa: E402
    build_language_alert_candidate,
    get_global_language_quality,
    get_offer_language_quality,
    get_recent_nonstandard_scopes,
    is_potential_quality_signal,
    normalize_language_code,
    record_language_alert_sent,
)


def main() -> int:
    assert normalize_language_code("UK_ua") == "uk-ua"
    assert normalize_language_code(None) == ""
    assert is_potential_quality_signal(None) is True
    assert is_potential_quality_signal("de") is True
    assert is_potential_quality_signal("ru-RU") is False
    now = datetime(2026, 8, 26, 12, 0, tzinfo=timezone.utc)
    with TemporaryDirectory() as temp_dir:
        engine = create_engine(f"sqlite:///{Path(temp_dir) / 'quality.sqlite3'}", future=True)
        Session = sessionmaker(bind=engine, expire_on_commit=False)
        Base.metadata.create_all(engine)
        assert TrafficQualityAlertDelivery.__tablename__ in inspect(engine).get_table_names()
        assert "idx_leads_quality_link_window" in {
            item["name"] for item in inspect(engine).get_indexes("leads")
        }
        with Session() as s:
            worker_bad = Worker(tg_id=101, display_name="Source A", is_approved=True)
            worker_peer = Worker(tg_id=202, display_name="Source B", is_approved=True)
            s.add_all([worker_bad, worker_peer])
            s.flush()
            offer = Offer(title="Open", channel_id=-1001, price_uah=100, description="", is_open=True)
            s.add(offer)
            s.flush()
            link = "https://t.me/+QUALITY"
            s.add(WorkerOfferLink(
                worker_id=worker_bad.id,
                offer_id=offer.id,
                invite_link=link,
                invite_code="QUALITY",
                link_name="quality-link",
            ))
            lead_id = 1
            # Unknown values are retained but excluded from the percentage.
            for code, amount in (("ar", 12), ("ru", 8), (None, 7)):
                for index in range(amount):
                    s.add(Lead(
                        id=lead_id,
                        offer_id=offer.id,
                        worker_id=worker_bad.id,
                        user_tg_id=10_000 + lead_id,
                        source_channel_id=-200_000 - lead_id,
                        invited_by_link=link,
                        invited_by_code="QUALITY",
                        language_code=code,
                        worker_price_uah=100,
                        created_at=now - timedelta(minutes=index),
                    ))
                    lead_id += 1
            for index in range(30):
                s.add(Lead(
                    id=lead_id,
                    offer_id=offer.id,
                    worker_id=worker_peer.id,
                    user_tg_id=10_000 + lead_id,
                    source_channel_id=-200_000 - lead_id,
                    invited_by_link="https://t.me/+PEER",
                    invited_by_code="PEER",
                    language_code="uk",
                    worker_price_uah=100,
                    created_at=now - timedelta(minutes=index),
                ))
                lead_id += 1
            s.commit()

            offer_stats = get_offer_language_quality(s, offer.id)
            bad_row = next(row for row in offer_stats["rows"] if row["worker_id"] == worker_bad.id)
            assert bad_row["known"] == 20
            assert bad_row["unknown"] == 7
            assert bad_row["nonstandard"] == 12
            assert bad_row["share_bp"] == 6000

            candidate = build_language_alert_candidate(
                s, offer.id, worker_bad.id, link, now_utc=now
            )
            assert candidate is not None
            assert candidate["delivery_generation"] == "initial"
            signal_key = app._traffic_quality_signal_key(candidate)
            changed_live_counts = dict(candidate)
            changed_live_counts["known"] = int(candidate["known"]) + 100
            changed_live_counts["nonstandard"] = int(candidate["nonstandard"]) + 100
            assert app._traffic_quality_signal_key(changed_live_counts) == signal_key
            assert get_recent_nonstandard_scopes(s, now_utc=now) == [
                (offer.id, worker_bad.id, link)
            ]
            assert candidate["share_bp"] == 6000
            assert candidate["peer_share_bp"] == 0
            record_language_alert_sent(s, candidate)
            # The same signal cannot spam admins during the durable cooldown.
            assert get_recent_nonstandard_scopes(
                s, now_utc=now + timedelta(minutes=1)
            ) == []
            assert build_language_alert_candidate(
                s, offer.id, worker_bad.id, link, now_utc=now + timedelta(minutes=1)
            ) is None

            # Once frozen, live rows for the same pair must not double count.
            offer.is_open = False
            s.add(OfferWorkerFinal(
                offer_id=offer.id,
                worker_id=worker_bad.id,
                raw_leads=27,
                final_earned_cents=2700,
                snapshot_complete=True,
                created_at=now,
            ))
            bad_leads = s.query(Lead).filter(Lead.worker_id == worker_bad.id).all()
            for lead in bad_leads:
                s.add(OfferWorkerFinalLead(
                    offer_id=offer.id,
                    worker_id=worker_bad.id,
                    source_lead_id=lead.id,
                    user_tg_id=lead.user_tg_id,
                    invited_by_link=lead.invited_by_link,
                    language_code=lead.language_code,
                    worker_price_uah=lead.worker_price_uah,
                    created_at=lead.created_at,
                ))
            s.commit()
            mixed_offer_stats = get_offer_language_quality(s, offer.id)
            mixed_peer = next(
                row for row in mixed_offer_stats["rows"]
                if row["worker_id"] == worker_peer.id
            )
            assert mixed_peer["total"] == 30
            assert mixed_offer_stats["totals"]["total"] == 57
            global_stats = get_global_language_quality(s)
            global_bad = next(row for row in global_stats["rows"] if row["worker_id"] == worker_bad.id)
            assert global_bad["total"] == 27
            assert global_bad["share_bp"] == 6000

            # Regression: missing legacy rows must be calculated per
            # (offer, worker), not against this worker's frozen rows from all
            # other offers combined.
            legacy_offer = Offer(
                title="Legacy closed",
                channel_id=-1002,
                price_uah=100,
                description="",
                is_open=False,
                stop_at=now,
            )
            s.add(legacy_offer)
            s.flush()
            s.add(OfferWorkerFinal(
                offer_id=legacy_offer.id,
                worker_id=worker_bad.id,
                raw_leads=5,
                final_earned_cents=500,
                snapshot_complete=False,
                created_at=now,
            ))
            s.commit()
            global_stats = get_global_language_quality(s)
            global_bad = next(row for row in global_stats["rows"] if row["worker_id"] == worker_bad.id)
            assert global_bad["total"] == 32
            assert global_bad["known"] == 20
            assert global_bad["unknown"] == 12
            assert global_bad["nonstandard"] == 12
            assert global_bad["share_bp"] == 6000

            # A 1/1 source has 100%, but must not outrank a statistically
            # qualified 12/20 source in the administrator risk list.
            tiny_worker = Worker(tg_id=303, display_name="Tiny sample", is_approved=True)
            tiny_offer = Offer(
                title="Tiny open",
                channel_id=-1003,
                price_uah=100,
                description="",
                is_open=True,
            )
            s.add_all([tiny_worker, tiny_offer])
            s.flush()
            s.add(Lead(
                offer_id=tiny_offer.id,
                worker_id=tiny_worker.id,
                user_tg_id=99_999,
                source_channel_id=-99_999,
                invited_by_link="https://t.me/+TINY",
                invited_by_code="TINY",
                language_code="de",
                worker_price_uah=100,
                created_at=now,
            ))
            s.commit()
            ranked = get_global_language_quality(s)["rows"]
            assert ranked[0]["worker_id"] == worker_bad.id
            tiny_row = next(row for row in ranked if row["worker_id"] == tiny_worker.id)
            assert tiny_row["share_bp"] == 10000
            assert tiny_row["sample_ready"] is False

            escalation_worker = Worker(tg_id=404, display_name="Escalation", is_approved=True)
            escalation_offer = Offer(
                title="Escalation open",
                channel_id=-1004,
                price_uah=100,
                description="",
                is_open=True,
            )
            s.add_all([escalation_worker, escalation_offer])
            s.flush()
            escalation_link = "https://t.me/+ESCALATION"
            for index in range(20):
                s.add(Lead(
                    offer_id=escalation_offer.id,
                    worker_id=escalation_worker.id,
                    user_tg_id=200_000 + index,
                    source_channel_id=-300_000 - index,
                    invited_by_link=escalation_link,
                    invited_by_code="ESCALATION",
                    language_code="ar" if index < 8 else "ru",
                    worker_price_uah=100,
                    created_at=now - timedelta(seconds=index),
                ))
            s.commit()
            first_escalation = build_language_alert_candidate(
                s, escalation_offer.id, escalation_worker.id, escalation_link, now_utc=now
            )
            assert first_escalation is not None and first_escalation["share_bp"] == 4000
            record_language_alert_sent(s, first_escalation)
            for index in range(12):
                s.add(Lead(
                    offer_id=escalation_offer.id,
                    worker_id=escalation_worker.id,
                    user_tg_id=210_000 + index,
                    source_channel_id=-310_000 - index,
                    invited_by_link=escalation_link,
                    invited_by_code="ESCALATION",
                    language_code="ar",
                    worker_price_uah=100,
                    created_at=now + timedelta(minutes=10, seconds=index),
                ))
            s.commit()
            assert build_language_alert_candidate(
                s,
                escalation_offer.id,
                escalation_worker.id,
                escalation_link,
                now_utc=now + timedelta(minutes=10, seconds=20),
            ) is None
            escalated = build_language_alert_candidate(
                s,
                escalation_offer.id,
                escalation_worker.id,
                escalation_link,
                now_utc=now + timedelta(minutes=31),
            )
            assert escalated is not None and int(escalated["share_bp"]) >= 6200
            assert escalated["delivery_generation"] != "initial"
            assert app._traffic_quality_signal_key(escalated) != app._traffic_quality_signal_key(first_escalation)

            # A large burst without Telegram language must produce its own
            # conservative warning.  It remains separate from the foreign-
            # language percentage and never blocks a worker automatically.
            unknown_worker = Worker(
                tg_id=505,
                display_name="Unknown burst",
                is_approved=True,
            )
            unknown_offer = Offer(
                title="Unknown-language open",
                channel_id=-1005,
                price_uah=100,
                description="",
                is_open=True,
            )
            s.add_all([unknown_worker, unknown_offer])
            s.flush()
            unknown_link = "https://t.me/+UNKNOWN"
            for index in range(30):
                s.add(Lead(
                    offer_id=unknown_offer.id,
                    worker_id=unknown_worker.id,
                    user_tg_id=400_000 + index,
                    source_channel_id=-500_000 - index,
                    invited_by_link=unknown_link,
                    invited_by_code="UNKNOWN",
                    language_code=None,
                    worker_price_uah=100,
                    created_at=now - timedelta(seconds=index),
                ))
            s.commit()
            unknown_candidate = build_language_alert_candidate(
                s,
                unknown_offer.id,
                unknown_worker.id,
                unknown_link,
                now_utc=now,
            )
            assert unknown_candidate is not None
            assert unknown_candidate["signal_type"] == "unknown"
            assert unknown_candidate["known"] == 0
            assert unknown_candidate["unknown"] == 30
            assert unknown_candidate["share_bp"] == 10000
            unknown_alert_text = app._traffic_quality_alert_text(unknown_candidate)
            assert "аномально много заявок без language_code" in unknown_alert_text
            assert "автоматически не блокирует" in unknown_alert_text
            assert (unknown_offer.id, unknown_worker.id, unknown_link) in (
                get_recent_nonstandard_scopes(s, now_utc=now)
            )
            record_language_alert_sent(s, unknown_candidate)
            stored_unknown_alert = s.query(TrafficQualityAlert).filter_by(
                offer_id=unknown_offer.id,
                worker_id=unknown_worker.id,
            ).one()
            assert stored_unknown_alert.last_signal_type == "unknown"
            assert stored_unknown_alert.last_nonstandard_count == 30
            global_after_unknown = get_global_language_quality(s)
            unknown_row = next(
                row for row in global_after_unknown["rows"]
                if row["worker_id"] == unknown_worker.id
            )
            assert unknown_row["unknown_sample_ready"] is True
            assert unknown_row["unknown_alert_ready"] is True
            assert unknown_row["unknown_share_bp"] == 10000
            rich_quality, plain_quality = app._global_stats_quality_content(
                {
                    "quality_rows": global_after_unknown["rows"],
                    "quality_totals": global_after_unknown["totals"],
                },
                "test",
            )
            assert "Unknown burst" in rich_quality
            assert "30/30" in rich_quality
            assert "Без языка: 30/30" in plain_quality
            assert build_language_alert_candidate(
                s,
                unknown_offer.id,
                unknown_worker.id,
                unknown_link,
                now_utc=now + timedelta(minutes=1),
            ) is None

            small_unknown_worker = Worker(
                tg_id=606,
                display_name="Small unknown sample",
                is_approved=True,
            )
            small_unknown_offer = Offer(
                title="Small unknown",
                channel_id=-1006,
                price_uah=100,
                description="",
                is_open=True,
            )
            s.add_all([small_unknown_worker, small_unknown_offer])
            s.flush()
            small_unknown_link = "https://t.me/+SMALLUNKNOWN"
            for index in range(10):
                s.add(Lead(
                    offer_id=small_unknown_offer.id,
                    worker_id=small_unknown_worker.id,
                    user_tg_id=500_000 + index,
                    source_channel_id=-600_000 - index,
                    invited_by_link=small_unknown_link,
                    invited_by_code="SMALLUNKNOWN",
                    language_code=None,
                    worker_price_uah=100,
                    created_at=now - timedelta(seconds=index),
                ))
            s.commit()
            assert build_language_alert_candidate(
                s,
                small_unknown_offer.id,
                small_unknown_worker.id,
                small_unknown_link,
                now_utc=now,
            ) is None
        engine.dispose()

    print("OK: traffic-quality checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
