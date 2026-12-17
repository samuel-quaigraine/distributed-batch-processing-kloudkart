"""Reconcile a single-month reprocess (decision 6.6; the reconcile-rows skill, per month).

Checks, each of which fails the run (after recording it):
  * events: rows read from the read set = rows the gate counted in those files, per source;
    for the month, raw (independent re-read of the read set, by event_ts) = curated events of the
    month + events rejects of the month, per source; row ids over the read set: every raw row
    lands once in events or rejects, and every row this run wrote has a raw ancestor.
  * order lines: row ids over the rows read (raw order time in the month's raw range): every raw
    row lands once in order_lines (any month) or rejects, and every curated line of the month and
    every order-line reject of the month has a raw ancestor in them.
  * corrections: in total, as in a full run (one small file).
The per-export-file balance of order lines and the gate total for order lines stay full-run
checks: a month run reads a filtered part of each export, which no footer count describes.
Rows go to {ns}.reconciliation; the report work/reports/reconcile_<dataset>.json carries
"month", which check_month_equals_rebuild.py requires.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common.logs import get_logger
from steps import apply_corrections, load_events, load_order_lines, month_scope, reconcile, row_identity, source_files

log = get_logger("build_history")


def _rejects(spark: SparkSession, ns: str, sources: list[str]) -> DataFrame:
    return spark.table(f"{ns}.rejects").where(F.col("source").isin(sources))


def _in(column: str, low_high: tuple) -> F.Column:
    low, high = (F.lit(t).cast("timestamp") for t in low_high)
    return (F.col(column) >= low) & (F.col(column) < high)


def month_curated_events(spark: SparkSession, ns: str, month: str) -> DataFrame:
    """Row ids of the curated events of month M (source, source_file, source_row, data_month); the path
    is joined back from source_files (redesign STEP 1).

    Selects by an event_ts range [first of M, first of M+1) so Iceberg prunes to month M's files
    (the table is partitioned by months(event_ts)). The session timezone is UTC (config.py), so the
    range keeps exactly the rows whose date_format(event_ts, 'yyyy-MM') equals M.
    """
    return load_events.curated_ids(spark, ns, _in("event_ts", month_scope.bounds(month)))


def events(spark: SparkSession, ns: str, run_id: str, month: str, files: dict) -> tuple[list[dict], dict, dict]:
    """Balance rows for the month, the row-id check and rows read per source (for the gate check)."""
    sources = list(load_events.SOURCES.values())
    raw_ids = load_events.read_raw_ids(spark, files)
    raw = reconcile.counts(raw_ids)
    read = {s: sum(n for (src, _), n in raw.items() if src == s) for s in sources}
    curated = month_curated_events(spark, ns, month)
    rejected = {k: v for k, v in reconcile.rejected_counts(spark, ns, sources).items() if k[1] == month}
    rows = reconcile.balance_rows({k: v for k, v in raw.items() if k[1] == month},
                                  reconcile.counts(curated), rejected, run_id)
    table = spark.table(f"{ns}.events")
    near_ids = table.where(_in("event_ts", month_scope.landing_range(month))).select("file_id", "row_index")
    near = row_identity.with_paths(near_ids, source_files.paths(spark, ns)).select("source_file", "source_row")
    rej = _rejects(spark, ns, sources)
    landed = near.unionByName(rej.select("source_file", "source_row"))
    required = (curated.select("source_file", "source_row")
                .unionByName(rej.where(F.col("data_month") == month).select("source_file", "source_row")))
    return rows, reconcile.scoped_id_check(raw_ids, landed, required), read


def order_lines(spark: SparkSession, ns: str, month: str, files: dict) -> tuple[dict, int]:
    """Row-id check over the order-line rows the month run read, and how many it read."""
    raw_ids = load_order_lines.read_raw_ids(spark, files, month_scope.order_raw_range(month))
    rej = _rejects(spark, ns, [load_order_lines.SOURCE])
    table = spark.table(f"{ns}.order_lines")
    landed = table.select("source_file", "source_row").unionByName(rej.select("source_file", "source_row"))
    required = (table.where(_in("order_ts", month_scope.bounds(month))).select("source_file", "source_row")
                .unionByName(rej.where(F.col("data_month") == month).select("source_file", "source_row")))
    return reconcile.scoped_id_check(raw_ids, landed, required), raw_ids.count()


def corrections(spark: SparkSession, ns: str, run_id: str, path: str) -> tuple[list[dict], dict]:
    return reconcile.balance_and_ids(spark, ns, run_id, apply_corrections.read_raw_ids(spark, path),
                                     apply_corrections.curated_ids(spark, ns), [apply_corrections.SOURCE])


def run(spark: SparkSession, ns: str, dataset: str, run_id: str, month: str, inputs: dict,
        gate_raw: dict, extra: dict) -> None:
    """inputs: event_files, order_files, corrections_path. Logs, records and reports, then fails
    if anything is off."""
    event_rows, event_ids, read = events(spark, ns, run_id, month, inputs["event_files"])
    order_ids, order_rows_read = order_lines(spark, ns, month, inputs["order_files"])
    corr_rows, corr_ids = corrections(spark, ns, run_id, inputs["corrections_path"])
    rows = event_rows + corr_rows
    ids = {"events": event_ids, "order_lines": order_ids, "corrections": corr_ids}
    gate = {s: (gate_raw.get(s, 0), n) for s, n in read.items() if gate_raw.get(s, 0) != n}
    gate.update(reconcile.gate_mismatches(corr_rows, gate_raw))
    for r in rows:
        log.info("balance %s %s raw=%d curated=%d rejected=%d %s %s", r["source"], r["data_month"], r["raw_rows"],
                 r["curated_rows"], r["rejected_rows"], r["rejected_by_reason"], "OK" if r["balance_ok"] else "FAIL")
    log.info("gate mismatches %s; row ids %s; order-line rows read %d", gate or "none", ids, order_rows_read)
    reconcile.record(spark, ns, rows)
    report = reconcile.write_report(dataset, run_id, rows, gate, ids,
                                    {"month": month, "order_lines_rows_read": order_rows_read, **extra})
    log.info("reconcile report %s", report)
    reconcile.fail_if_unbalanced(rows, gate, ids)
