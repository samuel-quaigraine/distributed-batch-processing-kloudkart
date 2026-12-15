"""Small helpers shared by the profiling checks. Built-in Spark functions only."""

import datetime as dt
import decimal

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# Values that mean "missing" even though the cell is not NULL.
NULL_TOKENS = ("", "null", "none", "n/a", "na", "nan", "-", "unknown")


def rows(df: DataFrame, limit: int = 50) -> list[dict]:
    """Collect a small result as JSON-friendly dicts."""
    return [{k: _plain(v) for k, v in r.asDict().items()} for r in df.limit(limit).collect()]


def _plain(v):
    if isinstance(v, decimal.Decimal):
        return float(v)
    if isinstance(v, (dt.date, dt.datetime)):
        return v.isoformat()
    return v


def vocab(df: DataFrame, col: str, limit: int = 40) -> list[dict]:
    """Distinct values with counts, most frequent first (NULL included)."""
    return rows(df.groupBy(col).count().orderBy(F.desc("count")), limit)


def null_profile(df: DataFrame, cols: list[str]) -> dict:
    """Per column: real NULLs and string 'null tokens' ('' / 'NULL' / 'N/A' ...)."""
    exprs = []
    for c in cols:
        exprs.append(F.sum(F.col(c).isNull().cast("long")).alias(f"{c}__null"))
        if dict(df.dtypes)[c] == "string":
            token = F.lower(F.trim(F.col(c))).isin(*NULL_TOKENS)
            exprs.append(F.sum(token.cast("long")).alias(f"{c}__token"))
    return rows(df.agg(*exprs), 1)[0]


def id_pattern(col: str) -> Column:
    """Shape of an identifier: digits -> 9, letters -> a (e.g. 'KK-1003261' -> 'aa-9999999')."""
    return F.regexp_replace(F.regexp_replace(F.col(col), "[0-9]", "9"), "[A-Za-z]", "a")


def patterns(df: DataFrame, col: str, limit: int = 10) -> list[dict]:
    return rows(df.groupBy(id_pattern(col).alias("pattern")).count()
                .orderBy(F.desc("count")), limit)


def in_history(ts: Column) -> Column:
    return (ts >= F.lit("2024-10-01").cast("timestamp_ntz")) & \
           (ts < F.lit("2026-10-01").cast("timestamp_ntz"))


def daily_gaps(daily: list[dict], key: str = "day", value: str = "n") -> dict:
    """Days with no rows, or under half the median of the surrounding 15 days."""
    days = {d[key]: d[value] for d in daily}
    if not days:
        return {"days": 0}
    start = dt.date.fromisoformat(min(days))
    end = dt.date.fromisoformat(max(days))
    series = [(start + dt.timedelta(i)).isoformat() for i in range((end - start).days + 1)]
    missing, low = [], []
    for i, day in enumerate(series):
        n = days.get(day, 0)
        window = sorted(days.get(d, 0) for d in series[max(0, i - 7): i + 8])
        median = window[len(window) // 2]
        if n == 0:
            missing.append(day)
        elif n < 0.5 * median:
            low.append({"day": day, "n": n, "median_15d": median})
    return {"first": series[0], "last": series[-1], "calendar_days": len(series),
            "days_with_rows": len(days), "missing_days": missing, "low_days": low}
