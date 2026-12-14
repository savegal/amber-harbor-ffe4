
import argparse
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from db import session, Worker

def main():
    p = argparse.ArgumentParser(description="Quickly add/approve a worker")
    p.add_argument("--tg_id", type=int, required=True, help="Telegram user id")
    p.add_argument("--name", type=str, default="Tester", help="Display name")
    p.add_argument("--username", type=str, default=None, help="@username without @")
    p.add_argument("--approved", action="store_true", help="Set is_approved=1")
    args = p.parse_args()

    with session() as s:
        worker = s.query(Worker).filter(Worker.tg_id == args.tg_id).one_or_none()
        if worker:
            if args.approved and not worker.is_approved:
                worker.is_approved = True
                worker.approved_at = datetime.now(timezone.utc)
                s.commit()
                print("Approved existing worker:", worker.id, worker.display_name or worker.username)
            else:
                print("Worker already exists:", worker.id, worker.display_name or worker.username)
            return

        worker = Worker(
            tg_id=args.tg_id,
            display_name=args.name,
            username=args.username,
            is_approved=bool(args.approved),
            approved_at=datetime.now(timezone.utc) if args.approved else None,
        )
        s.add(worker)
        s.commit()
        print(
            "Created worker:",
            worker.id,
            worker.display_name or worker.username,
            "approved:",
            worker.is_approved,
        )

if __name__ == "__main__":
    main()
