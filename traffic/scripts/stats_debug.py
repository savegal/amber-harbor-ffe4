from __future__ import annotations

import argparse
import sys
from decimal import Decimal
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from db import session
from stats_service import get_offer_diagnostic_snapshot, get_worker_diagnostic_snapshot


def _fmt_money(cents: int) -> str:
    return str((Decimal(int(cents or 0)) / Decimal("100")).normalize())


def main() -> int:
    parser = argparse.ArgumentParser(description="Debug canonical stats snapshots.")
    parser.add_argument("--worker-id", type=int, help="Worker ID for worker stats dump")
    parser.add_argument("--offer-id", type=int, help="Offer ID for offer stats dump")
    args = parser.parse_args()

    if not args.worker_id and not args.offer_id:
        parser.error("Provide --worker-id or --offer-id")

    with session() as s:
        if args.worker_id:
            from app import _calculate_worker_balance

            snapshot = get_worker_diagnostic_snapshot(s, args.worker_id, balance_resolver=_calculate_worker_balance)
            print(f"worker_id: {snapshot['worker_id']}")
            print(f"raw_total_leads: {snapshot['raw_total_leads']}")
            print(f"effective_total_leads: {snapshot['effective_total_leads']}")
            print(f"earned_by_leads_cents: {snapshot['earned_by_leads_cents']} ({_fmt_money(snapshot['earned_by_leads_cents'])} грн)")
            print(f"adjustments_cents: {snapshot['adjustments_cents']} ({_fmt_money(snapshot['adjustments_cents'])} грн)")
            print(f"total_earned_cents: {snapshot['total_earned_cents']} ({_fmt_money(snapshot['total_earned_cents'])} грн)")
            print(f"payable_balance_cents: {snapshot['payable_balance_cents']} ({_fmt_money(snapshot['payable_balance_cents'])} грн)")
            print("per_offer:")
            for item in snapshot["per_offer"]:
                title = item.get("offer_title") or f"Offer #{item['offer_id']}"
                print(
                    f"  - offer_id={item['offer_id']} title={title!r} "
                    f"raw={item['raw_leads']} effective={item['effective_leads']} "
                    f"earned_by_leads_cents={item['earned_by_leads_cents']}"
                )

        if args.offer_id:
            snapshot = get_offer_diagnostic_snapshot(s, args.offer_id)
            print(f"offer_id: {snapshot['offer_id']}")
            print(f"raw_total_leads: {snapshot['raw_total_leads']}")
            print(f"effective_total_leads: {snapshot['effective_total_leads']}")
            print("per_worker:")
            for item in snapshot["per_worker"]:
                print(
                    f"  - worker_id={item['worker_id']} raw={item['raw_leads']} "
                    f"effective={item['effective_leads']}"
                )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
