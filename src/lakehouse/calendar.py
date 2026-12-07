"""Colombian business calendar built on the ``holidays`` package.

BVC trading days mostly follow national public holidays. A few exchange-specific closures
(for example 24 and 31 December) are not public holidays, so gap checks use a tolerance
instead of an exact match. See the README, section "Limitations".
"""

from __future__ import annotations

from datetime import date, timedelta
from functools import lru_cache

import holidays


@lru_cache(maxsize=None)
def _holidays_for(year: int) -> frozenset[date]:
    return frozenset(holidays.Colombia(years=year).keys())


def is_holiday(d: date) -> bool:
    return d in _holidays_for(d.year)


def is_business_day(d: date) -> bool:
    return d.weekday() < 5 and not is_holiday(d)


def business_days(start: date, end: date) -> list[date]:
    """All Colombian business days in ``[start, end]`` (inclusive)."""
    out, cur = [], start
    while cur <= end:
        if is_business_day(cur):
            out.append(cur)
        cur += timedelta(days=1)
    return out


def business_days_between(start: date, end: date) -> int:
    """Number of business days after ``start`` up to and including ``end`` (0 when end<=start)."""
    if end <= start:
        return 0
    return len(business_days(start + timedelta(days=1), end))


def calendar_rows(start: date, end: date) -> list[tuple[date, bool, bool, bool]]:
    """Rows of ``(cal_date, is_weekend, is_col_holiday, is_business_day)``."""
    rows, cur = [], start
    while cur <= end:
        weekend = cur.weekday() >= 5
        hol = is_holiday(cur)
        rows.append((cur, weekend, hol, (not weekend) and (not hol)))
        cur += timedelta(days=1)
    return rows


def calendar_df(spark, start: date, end: date):
    """Spark DataFrame with the Colombian calendar for ``[start, end]``."""
    return spark.createDataFrame(
        calendar_rows(start, end),
        "cal_date date, is_weekend boolean, is_col_holiday boolean, is_business_day boolean",
    )
