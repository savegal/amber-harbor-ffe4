"""Regression checks for snapshot-bound financial/destructive confirmations."""

from __future__ import annotations

import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app
from db import (
    AdminActionConfirmation,
    Base,
    Lead,
    Offer,
    Payment,
    PaymentItem,
    Worker,
)


def main() -> int:
    with TemporaryDirectory() as temp_dir:
        engine = create_engine(f"sqlite:///{Path(temp_dir) / 'confirmations.sqlite3'}", future=True)
        Session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
        Base.metadata.create_all(engine)
        original_session = app.session
        app.session = lambda: Session()
        try:
            with Session.begin() as s:
                worker = Worker(
                    tg_id=99001,
                    username="audit_worker",
                    display_name="Audit Worker",
                    payout_method="T" + "A" * 33,
                    is_approved=True,
                    is_blocked=False,
                )
                offer = Offer(
                    title="Snapshot offer",
                    channel_id=-10099001,
                    price_uah=250,
                    description="",
                    is_open=False,
                )
                s.add_all([worker, offer])
                s.flush()
                payment = Payment(
                    worker_id=worker.id,
                    usdt_trc20=worker.payout_method,
                    amount_uah=1000,
                    status="pending",
                    origin="worker_request",
                )
                s.add(payment)
                s.flush()
                item = PaymentItem(
                    payment_id=payment.id,
                    offer_id=offer.id,
                    leads_count=4,
                    price_uah=250,
                    subtotal_uah=1000,
                )
                s.add(item)
                s.flush()
                worker_id = int(worker.id)
                offer_id = int(offer.id)
                payment_id = int(payment.id)

            with Session.begin() as s:
                original_hash = app._payment_confirmation_fingerprint(s, payment_id)
                token = app._issue_admin_action_confirmation_tx(
                    s,
                    action_kind="payment_mark_paid",
                    admin_tg_id=7001,
                    subject_key=f"payment:{payment_id}",
                    snapshot_hash=original_hash,
                )

            with Session.begin() as s:
                ok, message, _ = app._validate_admin_action_confirmation_tx(
                    s,
                    token=token,
                    action_kind="payment_mark_paid",
                    admin_tg_id=7001,
                    subject_key=f"payment:{payment_id}",
                    current_snapshot_hash=app._payment_confirmation_fingerprint(s, payment_id),
                )
                assert ok is True and not message

            with Session.begin() as s:
                ok, _message, _ = app._validate_admin_action_confirmation_tx(
                    s,
                    token=token,
                    action_kind="payment_mark_paid",
                    admin_tg_id=7001,
                    subject_key=f"payment:{payment_id}",
                    current_snapshot_hash=app._payment_confirmation_fingerprint(s, payment_id),
                )
                assert ok is False, "a consumed confirmation must be one-use"

            with Session.begin() as s:
                stale_token = app._issue_admin_action_confirmation_tx(
                    s,
                    action_kind="payment_mark_paid",
                    admin_tg_id=7001,
                    subject_key=f"payment:{payment_id}",
                    snapshot_hash=app._payment_confirmation_fingerprint(s, payment_id),
                )
            with Session.begin() as s:
                payment = s.get(Payment, payment_id)
                item = s.scalar(select(PaymentItem).where(PaymentItem.payment_id == payment_id))
                payment.amount_uah = 1250
                item.subtotal_uah = 1250
            with Session.begin() as s:
                ok, message, _ = app._validate_admin_action_confirmation_tx(
                    s,
                    token=stale_token,
                    action_kind="payment_mark_paid",
                    admin_tg_id=7001,
                    subject_key=f"payment:{payment_id}",
                    current_snapshot_hash=app._payment_confirmation_fingerprint(s, payment_id),
                )
                assert ok is False
                assert "изменился" in message.lower()
                assert s.get(Payment, payment_id).status == "pending"

            with Session.begin() as s:
                wrong_admin_token = app._issue_admin_action_confirmation_tx(
                    s,
                    action_kind="offer_delete",
                    admin_tg_id=7001,
                    subject_key=f"offer:{offer_id}",
                    snapshot_hash=app._offer_delete_confirmation_fingerprint(s, offer_id),
                )
            with Session.begin() as s:
                ok, _message, _ = app._validate_admin_action_confirmation_tx(
                    s,
                    token=wrong_admin_token,
                    action_kind="offer_delete",
                    admin_tg_id=7002,
                    subject_key=f"offer:{offer_id}",
                    current_snapshot_hash=app._offer_delete_confirmation_fingerprint(s, offer_id),
                )
                assert ok is False, "another administrator must not reuse the preview token"

            with Session.begin() as s:
                delete_hash_before = app._offer_delete_confirmation_fingerprint(s, offer_id)
                s.add(Lead(
                    offer_id=offer_id,
                    worker_id=worker_id,
                    user_tg_id=88001,
                    source_channel_id=-10099001,
                    invited_by_link="https://t.me/+snapshot",
                    invited_by_code="snapshot",
                    worker_price_uah=250,
                ))
            with Session() as s:
                delete_hash_after = app._offer_delete_confirmation_fingerprint(s, offer_id)
                assert delete_hash_after != delete_hash_before
                assert s.scalar(select(AdminActionConfirmation.token).where(
                    AdminActionConfirmation.token == stale_token
                )) is not None
        finally:
            app.session = original_session
            engine.dispose()

    print("OK: critical action confirmation checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
