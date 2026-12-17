"""Register every raw file the schema gate checked in {ns}.source_files, with a stable file_id (redesign STEP 1).

Runs at the start of every build (full, --from-step or month), before any write, from the gate's own
file list: the files read are exactly the files checked, never a folder listing (drill 2: a file dropped
after the gate is never read unchecked).
  * file_id: assigned once. On the first build in order of the path string (the order Spark sorts it,
    probe P3); a file first seen later gets the next number after the highest. Never renumbered, so a
    month run and the rows already in the tables keep agreeing.
  * row_count: the gate's count. A known file whose count differs stops the run before anything is
    written: raw exports never change (CLAUDE.md rule 4), so a difference means the evidence moved.
Rerun-safe: a second run with the same files appends nothing. One build at a time (the runbook's rule);
two concurrent first runs could assign the same number twice.
Edge cases: a non-ASCII path stops the run (Python and Spark could then sort differently); a file over
2^32 - 1 rows stops it (raw_key holds row_index in 32 bits).
"""

import re

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common.lake import ensure_table, sql_statements

MAX_ROWS = 2**32 - 1
SCHEMA = "file_id int, source_file string, source string, file_month string, row_count bigint, first_run_id string"
MONTH_PATTERNS = (re.compile(r"/year=(\d{4})/month=(\d{2})/"), re.compile(r"/ingest_date=(\d{4})-(\d{2})-\d{2}/"),
                  re.compile(r"/export_date=(\d{4})-(\d{2})-\d{2}/"))


class SourceFileChangedError(RuntimeError):
    """A raw file's row count differs from the one recorded when it was first checked. Nothing written."""


class PathOrderError(RuntimeError):
    """file_ids of these sources are not in path order, so min(raw_key) would keep a different copy."""


def spark_path(local: str) -> str:
    """The gate's local path as Spark's _metadata.file_path reports it (probe P3: 0 unmatched)."""
    return "file:" + local


def file_month(path: str) -> str | None:
    for pattern in MONTH_PATTERNS:
        m = pattern.search(path)
        if m:
            return f"{m.group(1)}-{m.group(2)}"
    return None


def _new_rows(checked: list, known: dict, run_id: str) -> list[tuple]:
    seen = {spark_path(c.path): c for c in checked}
    changed = {p: (known[p][1], c.rows) for p, c in seen.items() if p in known and known[p][1] != c.rows}
    if changed:
        raise SourceFileChangedError(f"raw files changed since first checked (recorded, now): {changed}")
    new = sorted(p for p in seen if p not in known)
    bad = [p for p in new if not p.isascii() or seen[p].rows > MAX_ROWS]
    if bad:
        raise ValueError(f"cannot number these files (non-ASCII path or over {MAX_ROWS} rows): {bad[:5]}")
    start = max((v[0] for v in known.values()), default=0) + 1
    return [(start + i, p, seen[p].source, file_month(p), seen[p].rows, run_id) for i, p in enumerate(new)]


def migrate_rejects(spark: SparkSession, ns: str) -> bool:
    """Add file_id, row_index and raw_key to a rejects table created before STEP 1 (metadata only)."""
    table = ensure_table(spark, ns, "rejects")
    if "file_id" in spark.table(table).columns:
        return False
    for body in sql_statements("rejects_row_identity", ns):
        spark.sql(body)
    return True


def register(spark: SparkSession, ns: str, checked: list, run_id: str) -> dict:
    """Append the files not yet numbered; returns counts for the step log."""
    table = ensure_table(spark, ns, "source_files")
    known = {r.source_file: (r.file_id, r.row_count) for r in spark.table(table).collect()}
    rows = _new_rows(checked, known, run_id)
    if rows:
        spark.createDataFrame(rows, SCHEMA).writeTo(table).append()
    migrated = migrate_rejects(spark, ns)
    return {"source_files.known": len(known), "source_files.added": len(rows), "rejects.migrated": migrated}


def paths(spark: SparkSession, ns: str) -> DataFrame:
    """(file_id, source_file) for broadcast joins: about 9,300 rows."""
    return spark.table(f"{ns}.source_files").select("file_id", "source_file")


def ids(spark: SparkSession, ns: str) -> DataFrame:
    """(source_file, file_id), the same lookup keyed for the raw side."""
    return paths(spark, ns).select("source_file", F.col("file_id"))


def require_path_order(spark: SparkSession, ns: str, sources: list[str]) -> int:
    """Stop unless the file_ids of these sources rise with the path (redesign STEP 3).

    The event dedupe keeps the copy with the lowest raw_key, which is the lowest (source_file, row_index)
    only while file_ids follow path order. True for every file registered so far (assigned sorted); a file
    that arrives later with a path sorting before a known one would break it: the run stops before any
    write, and the fix is a decision (renumber in a full rebuild), not a silent change of kept copies.
    Paths are ASCII (register refuses others), so Python's sort equals Spark's. Returns files checked.
    """
    rows = (spark.table(f"{ns}.source_files").where(F.col("source").isin(sources))
            .select("source_file", "file_id").collect())
    ordered = [r.file_id for r in sorted(rows, key=lambda r: r.source_file)]
    breaks = [(a, b) for a, b in zip(ordered, ordered[1:]) if b <= a]
    if breaks:
        raise PathOrderError(f"{len(breaks)} file_id pairs out of path order in {ns}.source_files, first {breaks[:5]}")
    return len(rows)
