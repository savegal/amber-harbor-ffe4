"""
SQLite schema upgrade helper.

This script intentionally delegates schema creation and migrations to db.py.
Keeping a second hand-written schema here is dangerous because it can drift
from the ORM models and leave money-related columns missing.
"""
from __future__ import annotations

import os
import sys

sys.path.append(os.path.dirname(os.path.dirname(__file__)))

from config import CFG  # noqa: E402
from db import ensure_schema, init_db  # noqa: E402


def main() -> int:
    if not CFG.DATABASE_URL.startswith("sqlite:///"):
        print("This helper only supports sqlite:/// URLs.")
        return 0

    init_db()
    ensure_schema()
    print("upgrade complete.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
