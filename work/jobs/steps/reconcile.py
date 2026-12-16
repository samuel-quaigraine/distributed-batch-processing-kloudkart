"""Reconcile raw rows with curated rows and rejects (the reconcile-rows skill).

Three checks, each of which fails the run when it does not hold:
  1. gate total: rows read per source = rows the schema gate counted from the footers
     (CSV lines for CSV sources). Independent of Spark's reader.
  2. balance per source and unit: raw = curated + rejected. The unit is the month for
     events and the export file for order lines (PHASES.md 3.8). Raw comes from an
     independent re-read (read_raw_ids in each step module), not from the loader's frame;
     curated from the curated table; rejected from the rejects table.
  3. row ids (sources that carry source_file/source_row through to curated): every raw
     row id appears exactly once across curated + rejects, and every curated or rejected
     id has a raw row. Counted as missing / written_twice / no_raw_ancestor, all 0.
     File paths are swapped for small integers (broadcast join) before the shuffle, so
     the full-volume join moves two numbers per row instead of a long path.

Results go to {ns}.reconciliation (appended per run; the table is an audit log, so a
rerun adds a run rather than replacing one; tables from before step 3 get
source_file through migrate) and to work/reports/reconcile_<dataset>.json.
"""

import json
from collections import Counter, defaultdict

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

import config
from common.lake import ensure_table, sql_statements, table_comment

Key = tuple[str, str | None]  # (source, unit value): a month or a file; None for reference data
UNITS = ("data_month", "source_file")
MIGRATED_MARK = "or export file (order_lines)"   # in the table comment once migrate has finished

RECONCILIATION_SCHEMA = T.StructType([
    T.StructField("run_id", T.StringType()), T.StructField("source", T.StringType()),
    T.StructField("data_month", T.StringType()), T.StructField("raw_rows", T.LongType()),
    T.StructField("curated_rows", T.LongType()), T.StructField("rejected_rows", T.LongType()),
    T.StructField("rejected_by_reason", T.StringType()),
    T.StructField("balance_ok", T.BooleanType()), T.StructField("source_file", T.StringType())])


class ReconciliationError(RuntimeError):
    """Rows do not balance, or a row id is missing, doubled or has no raw ancestor."""


def counts(df: DataFrame, unit: str = "data_month") -> dict[Key, int]:
    """Rows per (source, unit) of a frame with a source column and the unit column."""
    return {(r.source, r[unit]): r["count"] for r in df.groupBy("source", unit).count().collect()}


def rejected_counts(spark: SparkSession, ns: str, sources: list[str],
                    unit: str = "data_month") -> dict[Key, Counter]:
    rows = (spark.table(f"{ns}.rejects").where(F.col("source").isin(sources))
            .groupBy("source", unit, "reason_code").count().collect())
    out: dict[Key, Counter] = defaultdict(Counter)
    for r in rows:
        out[(r.source, r[unit])][r.reason_code] = r["count"]
    return out


def balance_rows(raw: dict[Key, int], curated: dict[Key, int],
                 rejected: dict[Key, Counter], run_id: str, unit: str = "data_month") -> list[dict]:
    """One row per (source, unit) seen anywhere; balance_ok = raw = curated + rejected."""
    if unit not in UNITS:
        raise ValueError(f"unit {unit!r} not in {UNITS}")
    rows = []
    for key in sorted(set(raw) | set(curated) | set(rejected), key=lambda k: (k[0], k[1] or "")):
        r, c, rej = raw.get(key, 0), curated.get(key, 0), rejected.get(key, Counter())
        rows.append({"run_id": run_id, "source": key[0], "data_month": None, "source_file": None,
                     unit: key[1],
                     "raw_rows": r, "curated_rows": c, "rejected_rows": sum(rej.values()),
                     "rejected_by_reason": json.dumps(dict(sorted(rej.items()))),
                     "balance_ok": r == c + sum(rej.values())})
    return rows


def gate_mismatches(rows: list[dict], gate_raw: Counter) -> dict[str, tuple[int, int]]:
    """{source: (gate rows, rows read)} for every source where the two differ."""
    read = Counter()
    for row in rows:
        read[row["source"]] += row["raw_rows"]
    return {s: (gate_raw[s], n) for s, n in read.items() if gate_raw[s] != n}


class FileNumberCollisionError(RuntimeError):
    """Two raw file names share an xxhash64, so the row-id check could merge their rows."""


def _file_numbers(raw_ids: DataFrame, number=F.xxhash64) -> DataFrame:
    """source_file -> file_no = xxhash64(source_file): a short join key with no global ordering.

    Fix 3b (PHASES.md 4.d6): row_number() over an unpartitioned window ran in one task and logged
    "No Partition Defined" on every plan. A shared number would let a missing row A:5 hide behind a
    landed row B:5, so the run stops if any two names collide (expected pairs for 27,687 names:
    n^2/2^65 ~ 2e-11). Cached: one row per file, reused by the check and both joins. number: the
    numbering function of a column; tests pass a colliding one.
    """
    files = raw_ids.select("source_file").distinct().withColumn("file_no", number("source_file")).cache()
    n = files.agg(F.count("*").alias("files"), F.countDistinct("file_no").alias("numbers")).first()
    if n.files != n.numbers:
        files.unpersist()
        raise FileNumberCollisionError(f"{n.files} raw files but {n.numbers} distinct file numbers")
    return files


def id_check(spark: SparkSession, ns: str, raw_ids: DataFrame, curated_ids: DataFrame,
             sources: list[str]) -> dict[str, int]:
    """Counts of missing, written_twice and no_raw_ancestor row ids (all must be 0)."""
    files = _file_numbers(raw_ids)
    try:    # release the cached file list even if a count fails (code review 2026-12-16)
        rejected = (spark.table(f"{ns}.rejects").where(F.col("source").isin(sources))
                    .select("source_file", "source_row"))
        target = (curated_ids.select("source_file", "source_row").unionByName(rejected)
                  .join(F.broadcast(files), "source_file", "left"))
        raw = (raw_ids.join(F.broadcast(files), "source_file")
               .select("file_no", "source_row", F.lit(1).alias("is_raw")))
        landed = (target.where(F.col("file_no").isNotNull())
                  .groupBy("file_no", "source_row").agg(F.count("*").alias("landed")))
        joined = raw.join(landed, ["file_no", "source_row"], "full_outer")
        totals = joined.agg(
            F.sum(F.when(F.col("landed").isNull(), 1).otherwise(0)).alias("missing"),
            F.sum(F.when(F.col("landed") > 1, 1).otherwise(0)).alias("written_twice"),
            F.sum(F.when(F.col("is_raw").isNull(), 1).otherwise(0)).alias("no_raw_ancestor"),
        ).first()
        unknown_file = target.where(F.col("file_no").isNull()).count()
    finally:
        files.unpersist()
    return {"missing": totals.missing or 0, "written_twice": totals.written_twice or 0,
            "no_raw_ancestor": (totals.no_raw_ancestor or 0) + unknown_file}


def balance_and_ids(spark: SparkSession, ns: str, run_id: str, raw_ids: DataFrame, curated_ids: DataFrame,
                    sources: list[str], unit: str = "data_month") -> tuple[list[dict], dict[str, int]]:
    """Balance rows per (source, unit) plus the row-id check, for one source group."""
    rows = balance_rows(counts(raw_ids, unit), counts(curated_ids, unit),
                        rejected_counts(spark, ns, sources, unit), run_id, unit)
    return rows, id_check(spark, ns, raw_ids, curated_ids, sources)


def scoped_id_check(raw_ids: DataFrame, landed: DataFrame, required: DataFrame) -> dict[str, int]:
    """Row ids for a run that read only part of the raw files or rows (single-month reprocess, 6.6).

    raw_ids: the raw rows this run read. landed: every curated or rejected row that may descend from
    them (rows of other files are ignored). required: the rows this run wrote, each of which must
    have a raw ancestor in raw_ids. Same counts as id_check: missing, written_twice, no_raw_ancestor.
    """
    files = _file_numbers(raw_ids)
    try:    # release the cached file list even if a count fails (code review 2026-12-16)
        raw = (raw_ids.join(F.broadcast(files), "source_file")
               .select("file_no", "source_row", F.lit(1).alias("is_raw")))
        land = (landed.join(F.broadcast(files), "source_file").groupBy("file_no", "source_row")
                .agg(F.count("*").alias("landed")))
        side = raw.join(land, ["file_no", "source_row"], "left").agg(
            F.sum(F.when(F.col("landed").isNull(), 1).otherwise(0)).alias("missing"),
            F.sum(F.when(F.col("landed") > 1, 1).otherwise(0)).alias("written_twice")).first()
        req = required.join(F.broadcast(files), "source_file", "left")
        orphans = req.join(raw, ["file_no", "source_row"], "left_anti").count()
    finally:
        files.unpersist()
    return {"missing": side.missing or 0, "written_twice": side.written_twice or 0, "no_raw_ancestor": orphans}


def migrate(spark: SparkSession, ns: str) -> bool:
    """Add source_file to a reconciliation table created before step 3 (metadata only).

    Runs ddl/reconciliation_add_source_file.sql until both the column and the new table
    comment are in place, so a run that failed half-way finishes the job next time (review
    2026-12-15); ADD COLUMNS is skipped when the column exists, the comment statements are
    safe to repeat. Returns True when it changed the table.
    """
    table = ensure_table(spark, ns, "reconciliation")
    has_column = "source_file" in spark.table(table).columns
    if has_column and MIGRATED_MARK in table_comment(spark, table):
        return False
    for body in sql_statements("reconciliation_add_source_file", ns):
        if not (has_column and "ADD COLUMNS" in body):
            spark.sql(body)
    return True


def record(spark: SparkSession, ns: str, rows: list[dict]) -> None:
    migrate(spark, ns)
    table = f"{ns}.reconciliation"
    (spark.createDataFrame(rows, RECONCILIATION_SCHEMA)
     .withColumn("checked_at", F.current_timestamp())
     .select(*spark.table(table).columns).writeTo(table).append())


def write_report(dataset: str, run_id: str, rows: list[dict], gate: dict, ids: dict,
                 extra: dict | None = None) -> str:
    config.REPORT_DIR.mkdir(parents=True, exist_ok=True)
    out = config.REPORT_DIR / f"reconcile_{dataset}.json"
    out.write_text(json.dumps({"run_id": run_id, "dataset": dataset,
                               "gate_mismatches": gate, "row_ids": ids, "balance": rows,
                               **(extra or {})},
                              indent=1))
    return str(out)


def fail_if_unbalanced(rows: list[dict], gate: dict, ids: dict) -> None:
    bad = [f"{r['source']} {r['source_file'] or r['data_month']}" for r in rows if not r["balance_ok"]]
    bad_ids = {f"{group}.{k}": v for group, counts_ in ids.items() for k, v in counts_.items() if v}
    if bad or gate or bad_ids:
        raise ReconciliationError(f"unbalanced months {bad}; gate mismatches {gate}; "
                                  f"row-id problems {bad_ids}")
