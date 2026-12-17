"""Per-file row-position fingerprints: does every raw row of a file land exactly once? (redesign STEP 4)

A raw Parquet file of n rows has row positions 0..n-1 (probe P2: _metadata.row_index), so what must
land from it is known from the schema gate's footer count alone, with no re-read of the raw data:
    rows n, position sum n(n-1)/2, sum of squares (n-1)n(2n-1)/6, min 0, max n-1.
The landed side is one narrow aggregate over curated rows plus rejects, grouped by (source, month,
file); the same aggregate gives the curated rows per month for the balance.

What it catches: a missing row, a doubled row, a row moved inside a file, a position past the end,
a row whose file is not a raw file of the run, and any two errors in one file (two equal-sum pairs
have different sums of squares). What it cannot see: three or more errors in one file arranged so
count, sum and sum of squares all stay equal (check_file_fingerprints.py shows one). That is why a
file that does not balance gets the exact row-id join, and --deep-reconcile runs that join on every
file (the drills, and the ADR's evidence).
Sums are decimal(38,0): a sum of squares over a file passes 2^63 near 2 billion rows.
"""

from collections import defaultdict

from pyspark.sql import DataFrame, Row
from pyspark.sql import functions as F

Fingerprint = tuple   # (rows, position sum, sum of squares, min position, max position)
EMPTY: Fingerprint = (0, 0, 0, None, None)
WIDE = "decimal(38,0)"


def expected(row_counts: dict[int, int]) -> dict[int, Fingerprint]:
    """file_id -> the fingerprint of positions 0..n-1, from the footer count n."""
    return {f: (n, n * (n - 1) // 2, (n - 1) * n * (2 * n - 1) // 6, 0 if n else None, n - 1 if n else None)
            for f, n in row_counts.items()}


def parts(rows: DataFrame) -> list[Row]:
    """One aggregate row per (source, data_month, file_id) of a frame with those columns and row_index."""
    pos = F.col("row_index").cast(WIDE)
    return (rows.groupBy("source", "data_month", "file_id")
            .agg(F.count(F.lit(1)).alias("rows"), F.sum(pos).alias("index_sum"),
                 F.sum(pos * pos).alias("index_sq_sum"),
                 F.min("row_index").alias("index_min"), F.max("row_index").alias("index_max"))
            .collect())


def by_file(all_parts: list[Row]) -> dict[int, Fingerprint]:
    """Combine parts (curated and rejects, every month) into one fingerprint per file_id."""
    acc: dict[int, list] = defaultdict(lambda: list(EMPTY))
    for p in all_parts:
        a = acc[p.file_id]
        a[0] += p.rows
        a[1] += int(p.index_sum)
        a[2] += int(p.index_sq_sum)
        a[3] = p.index_min if a[3] is None else min(a[3], p.index_min)
        a[4] = p.index_max if a[4] is None else max(a[4], p.index_max)
    return {f: tuple(a) for f, a in acc.items()}


def unbalanced(expected_: dict[int, Fingerprint], landed: dict[int, Fingerprint]) -> list[int]:
    """Files whose landed fingerprint differs from the expected one, plus landed files not expected."""
    files = set(expected_) | set(landed)
    return sorted(f for f in files if f is None or expected_.get(f) != landed.get(f, EMPTY))


def month_counts(all_parts: list[Row]) -> dict[tuple[str, str], int]:
    """(source, data_month) -> rows, for the balance."""
    out: dict[tuple[str, str], int] = defaultdict(int)
    for p in all_parts:
        out[(p.source, p.data_month)] += p.rows
    return dict(out)
