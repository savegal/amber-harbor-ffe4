"""Read-only monthly totals interface for optional archived bot history.

In Proxima Hub, the embedded archive is empty by default so clean startup shows
zero historical totals while retaining the interface for isolated fixtures.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, ROUND_HALF_UP


FX_SOURCE_URL = ""
FX_CUTOFF = ""


@dataclass(frozen=True)
class LegacyMonth:
    year: int
    month: int
    leads: int
    net_profit_kopeks: int
    rub_per_uah: Decimal
    approximate: bool = False

    @property
    def net_profit_rub_kopeks(self) -> int:
        return int(
            (Decimal(self.net_profit_kopeks) * self.rub_per_uah).quantize(
                Decimal("1"), rounding=ROUND_HALF_UP
            )
        )


LEGACY_MONTHS: tuple[LegacyMonth, ...] = ()

_BY_MONTH = {(row.year, row.month): row for row in LEGACY_MONTHS}


def legacy_month(year: int, month: int) -> LegacyMonth | None:
    y, m = int(year), int(month)
    for row in LEGACY_MONTHS:
        if row.year == y and row.month == m:
            return row
    return None


def oldest_legacy_month() -> LegacyMonth | None:
    return LEGACY_MONTHS[0] if LEGACY_MONTHS else None
