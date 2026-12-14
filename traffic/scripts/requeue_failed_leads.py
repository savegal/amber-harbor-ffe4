"""Explicitly return quarantined Telegram join requests to the durable queue."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from sqlalchemy import select

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from db import LeadIngestEvent, ensure_schema, session


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Повторно поставить failed-события заявок в очередь после устранения причины."
    )
    parser.add_argument(
        "--event-id",
        type=int,
        action="append",
        default=[],
        help="ID события; параметр можно указать несколько раз.",
    )
    parser.add_argument("--all", action="store_true", help="Выбрать все failed-события.")
    parser.add_argument(
        "--yes",
        action="store_true",
        help="Обязательное подтверждение для --all.",
    )
    return parser


def main() -> int:
    args = _parser().parse_args()
    event_ids = sorted({int(value) for value in args.event_id if int(value) > 0})
    if args.all and not args.yes:
        raise SystemExit("Для массового возврата укажи одновременно --all --yes.")
    if not args.all and not event_ids:
        raise SystemExit("Укажи --event-id ID или подтверждённый вариант --all --yes.")

    ensure_schema()
    with session() as s:
        query = select(LeadIngestEvent).where(LeadIngestEvent.status == "failed")
        if not args.all:
            query = query.where(LeadIngestEvent.id.in_(event_ids))
        rows = list(s.scalars(query.order_by(LeadIngestEvent.id.asc())).all())
        for row in rows:
            row.status = "pending"
            row.attempts = 0
            row.next_attempt_at = None
            row.claimed_at = None
            row.processed_at = None
            s.add(row)
        s.commit()

    print(f"Requeued failed lead events: {len(rows)}")
    if not args.all:
        found = {int(row.id) for row in rows}
        missing = [value for value in event_ids if value not in found]
        if missing:
            print("Not found or not failed: " + ", ".join(str(value) for value in missing))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
