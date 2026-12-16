"""Finance's corrections for one month, after a single-month reprocess of order_lines (decision 6.5).

Order, inside the month run, straight after the month's order lines are rewritten (4.2):
  1. stop unless order_lines is still at the snapshot the month's order-line step wrote
  2. classify every raw correction against the whole current order_lines, exactly as a full run
     does (steps/apply_corrections), then keep only the corrections whose line is in the month,
     and freeze them on the driver (4.10). For those lines the table holds the month just rebuilt,
     uncorrected, so every outcome equals the full run's. Corrections of other months are not
     looked at: their lines are already corrected, which a full run's rules would misread.
  3. remove the month's rows from corrections_applied (4.11: no stale audit trail if a stop follows)
  4. stop rules on the month's corrections; MERGE the applied ones (skipped when there are none)
  5. append the month's corrections_applied rows; before_snapshot_id = this run's pre-MERGE snapshot
  6. verify by time travel, before vs after, against this run's rows only
Left as they are, on purpose:
  * the tag before_corrections stays on the last full build: its "before" stays true for every
    other month (moving it would show corrected values as "before" there);
  * the corrections rejects: their outcomes do not depend on a month (NO_MATCHING_LINE has no
    line at all), and the month's own (REPEATED_CORRECTION, NO_CHANGE, INVALID_VALUE above the
    line value) are recomputed identically; a full rebuild replaces them all.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common.lake import current_snapshot, replace_all
from steps import apply_corrections as ac


def _month_keys(spark: SparkSession, table: str, bounds: tuple) -> DataFrame:
    low, high = (F.lit(t).cast("timestamp") for t in bounds)
    return spark.table(table).where((F.col("order_ts") >= low) & (F.col("order_ts") < high)).select(*ac.KEY)


def _drop_month_rows(spark: SparkSession, out: str, keys: DataFrame) -> int:
    """Rewrite corrections_applied without the month's rows (small table, frozen first). Returns rows removed."""
    current = spark.table(out)
    kept = current.join(keys, ac.KEY, "left_anti").collect()
    removed = current.count() - len(kept)
    if removed:
        replace_all(spark.createDataFrame(kept, current.schema), out)
    return removed


def apply_month(spark: SparkSession, path: str, ns: str, run_id: str, month_snapshot: int, bounds: tuple) -> dict:
    """Steps 1-6 of the module docstring. Returns counts per outcome for the month plus the verification."""
    table, out = f"{ns}.order_lines", f"{ns}.corrections_applied"
    if current_snapshot(spark, table) != month_snapshot:
        raise ac.CorrectionsStopError(f"{table} is not at the snapshot the month's order lines wrote "
                                      f"({month_snapshot}); rerun the month")
    keys = _month_keys(spark, table, bounds)
    everything = ac.classify(ac.type_corrections(ac.read_corrections_raw(spark, path)), spark.table(table))
    classified = ac.freeze(spark, everything.join(keys, ac.KEY, "left_semi"))
    found = {r.o: r["count"] for r in classified.groupBy(
        F.coalesce("_reason", F.lit("applied")).alias("o")).count().collect()}
    counts = {f"{ac.SOURCE}.{o}": found.pop(o, 0) for o in ac.OUTCOMES}
    if found:
        raise ac.CorrectionsStopError(f"outcome not in OUTCOMES: {found}")
    counts["corrections_applied.removed_for_month"] = _drop_month_rows(spark, out, keys)
    ac.require_decidable(classified)
    applied = classified.where(F.col("_reason").isNull())
    if not counts[f"{ac.SOURCE}.applied"]:
        return {**counts, "verify": "no correction for this month: no MERGE"}
    ac.merge(spark, table, applied)
    after = current_snapshot(spark, table)
    (ac.applied_rows(applied, run_id, month_snapshot, after)
     .select(*spark.table(out).columns).writeTo(out).append())
    counts.update(ac.verify(spark, ns, month_snapshot, after, only_run=run_id))
    return counts
