"""Apply Finance's corrections to {ns}.order_lines as one MERGE (PHASES.md step 4, 4.1-4.9).

Order, inside the same run as step 3 (4.2):
  1. stop unless order_lines is still at the snapshot step 3 wrote in this run (the build reads
     it just before the call, so the guard protects direct calls and reruns, not the build)
  2. classify every raw correction (below), freeze the result on the driver (4.10)
  3. tag that snapshot before_corrections (a tag survives snapshot expiry, 4.1), empty
     corrections_applied and drop the corrections rejects (4.11), so a stop leaves an audit
     trail that describes the uncorrected table, not the previous run
  4. stop rules (below); then MERGE the applied ones on (order_id, line_no), setting only
     discount_ghs (4.6-4.7) and correction_reason, Finance's reason text (Phase 5, 5.1)
  5. write corrections_applied and the corrections rejects
  6. verify by time travel, before vs after, line by line (4.9, 4.11); any failure fails the run

Each raw correction gets exactly one outcome, the first that applies:
  1. INVALID_VALUE        order_id missing, or line_no / correct_discount_ghs / raised_on does
                          not convert, or the discount is negative or not a plain amount with at
                          most 2 decimals (try_cast would round 10.005 to 10.01) (failed checks
                          named, 4.3, 4.11)
  2. NO_MATCHING_LINE     no curated line with that (order_id, line_no) (4.5)
  3. INVALID_VALUE        the discount is above the line value, quantity * unit_price_ghs (4.5)
  4. NO_CHANGE            the discount equals the line's current discount, nothing to change (4.11)
  5. REPEATED_CORRECTION  a later file row for a line already corrected with the same value
  6. applied
Stops: two valid values for one line (nothing says which Finance meant; a no-op beside a change
counts); a line to correct whose discount is not provably 0 (non-zero or NULL: replace vs add is
unsettled, ASSUMPTIONS A8); a line to correct whose value is NULL (the above-value check cannot run).
Writes are several commits (tag, clear, MERGE, corrections_applied, rejects); a crash between
them is repaired by rerunning from order_lines, and reconciliation fails loudly until then.
Why freeze (INC-001): a MERGE source must have a deterministic plan, and source_row comes from
monotonically_increasing_id(); and a cached frame that reads order_lines may be recomputed after
the MERGE, which would record corrected values as discount_before. Frozen rows have neither link.
"""

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

import schemas
from common.lake import (column_comment, current_snapshot, ensure_table, reject_frame, replace_all,
                         replace_rejects, sql_statements, table_comment)

SOURCE = "corrections"                                     # rejects.source value
TAG = "before_corrections"
KEY = ["order_id", "line_no"]
REASON = "correction_reason"                               # order_lines column the MERGE sets (5.1)
MAX_CORRECTIONS_IN_MEMORY = 100_000      # Finance's file has 1,891 rows (F-03); far above that, stop
PLAIN_AMOUNT = r"^[0-9]+(\.[0-9]{1,2})?$"  # cedis as Finance writes them: digits, at most 2 decimals
OUTCOMES = ("applied", "INVALID_VALUE", "NO_MATCHING_LINE", "NO_CHANGE", "REPEATED_CORRECTION")


class CorrectionsStopError(RuntimeError):
    """A correction the pipeline cannot decide alone, or a table not as step 3 left it."""


def read_corrections_raw(spark: SparkSession, path: str) -> DataFrame:
    """CSV as text, numbered in file order (one small file is read as one partition)."""
    raw = (spark.read.schema(schemas.CORRECTIONS_RAW).option("header", "true")
           .option("mode", "FAILFAST").csv(path))
    if raw.rdd.getNumPartitions() != 1:
        raise RuntimeError("finance_corrections.csv split into several partitions; row numbers would not follow the file")
    return (raw.withColumn("source_file", F.col("_metadata.file_path"))
            .withColumn("source_row", F.monotonically_increasing_id()))


def type_corrections(raw: DataFrame) -> DataFrame:
    """Typed columns plus _failed: the names of the failed checks, '' when the row is valid."""
    typed = raw.select(
        "order_id", F.col("line_no").try_cast("int").alias("line_no"),
        F.col("correct_discount_ghs").try_cast(schemas.MONEY).alias("correct_discount_ghs"),
        "reason", F.col("raised_on").try_cast("date").alias("raised_on"),
        F.to_json(F.struct(*[F.col(c) for c in schemas.CORRECTIONS_COLUMNS])).alias("_payload"),
        F.col("correct_discount_ghs").alias("_discount_text"), "source_file", "source_row")
    checks = {
        "order_id missing": F.col("order_id").isNull(),
        "line_no not an integer": F.col("line_no").isNull(),
        "correct_discount_ghs not a decimal": F.col("correct_discount_ghs").isNull(),
        "correct_discount_ghs not a plain amount (digits, at most 2 decimals)":
            F.col("_discount_text").isNotNull() & ~F.col("_discount_text").rlike(PLAIN_AMOUNT),
        "correct_discount_ghs negative": F.col("correct_discount_ghs") < 0,
        "raised_on not a date": F.col("raised_on").isNull(),
    }
    return (typed.withColumn("_failed", F.concat_ws("; ", *[F.when(c, F.lit(n)) for n, c in checks.items()]))
            .drop("_discount_text"))


def classify(typed: DataFrame, lines: DataFrame) -> DataFrame:
    """Add discount_before, _reason (NULL = applied), _detail and _values (distinct values per line)."""
    target = lines.select(*KEY, F.col("discount_ghs").alias("discount_before"),
                          (F.col("quantity") * F.col("unit_price_ghs")).alias("_line_value"),
                          F.lit(True).alias("_matched"))
    valid = F.col("_failed") == ""
    matched = F.coalesce(F.col("_matched"), F.lit(False))
    above = valid & matched & (F.col("correct_discount_ghs") > F.col("_line_value"))
    df = (typed.join(target, KEY, "left")
          .withColumn("_eligible", valid & matched & ~above.eqNullSafe(True)))
    per_line = Window.partitionBy(*KEY, "_eligible")
    first = per_line.orderBy("source_row")
    df = (df.withColumn("_copy", F.row_number().over(first))
          .withColumn("_first_row", F.first("source_row").over(first))
          .withColumn("_values", F.size(F.collect_set("correct_discount_ghs").over(per_line))))
    no_change = F.col("_eligible") & F.col("correct_discount_ghs").eqNullSafe(F.col("discount_before"))
    reason = (F.when(~valid, "INVALID_VALUE").when(~matched, "NO_MATCHING_LINE")
              .when(above, "INVALID_VALUE").when(no_change, "NO_CHANGE")
              .when(F.col("_copy") > 1, "REPEATED_CORRECTION"))
    detail = (F.when(~valid, F.col("_failed"))
              .when(~matched, F.lit("no order line with this order_id and line_no"))
              .when(above, F.concat(F.lit("correct_discount_ghs "), F.col("correct_discount_ghs").cast("string"),
                                    F.lit(" above the line value "), F.col("_line_value").cast("string")))
              .when(no_change, F.concat(F.lit("correct_discount_ghs equals the current discount_ghs "),
                                        F.col("discount_before").cast("string"), F.lit(" (nothing to change)")))
              .when(F.col("_copy") > 1, F.concat(F.lit("same line and value as row "),
                                                 F.col("_first_row").cast("string"), F.lit(" (applied once)"))))
    return df.withColumn("_reason", reason).withColumn("_detail", detail)


def _stop_if_any(df: DataFrame, what: str, cols: list[str]) -> None:
    sample = df.select(*cols).limit(10).collect()
    if sample:
        raise CorrectionsStopError(f"{what} (first {len(sample)} rows {cols}): {[tuple(r) for r in sample]}")


def require_decidable(classified: DataFrame) -> None:
    """Stop before the MERGE on conflicting values, a discount not provably 0, or an unknown line value (4.5, 4.11)."""
    eligible = F.col("_eligible")
    _stop_if_any(classified.where(eligible & (F.col("_values") > 1)),
                 "one line has corrections with different values", KEY + ["correct_discount_ghs", "source_row"])
    _stop_if_any(classified.where(eligible & ~F.col("discount_before").eqNullSafe(0)),
                 "line to correct has a discount that is not 0 (or NULL); replace or add is for Finance to say (A8)",
                 KEY + ["discount_before", "correct_discount_ghs"])
    _stop_if_any(classified.where(eligible & F.col("_line_value").isNull()),
                 "line to correct has a NULL quantity or unit price; the above-value check cannot run",
                 KEY + ["correct_discount_ghs"])


def freeze(spark: SparkSession, classified: DataFrame) -> DataFrame:
    """The classified rows copied to the driver and rebuilt: no lineage to order_lines or to the row ids."""
    rows = classified.limit(MAX_CORRECTIONS_IN_MEMORY + 1).collect()
    if len(rows) > MAX_CORRECTIONS_IN_MEMORY:
        raise CorrectionsStopError(f"more than {MAX_CORRECTIONS_IN_MEMORY:,} corrections; "
                                   "freezing them on the driver is no longer safe (INC-001 fix)")
    return spark.createDataFrame(rows, classified.schema)


def sync_comments(spark: SparkSession, ns: str) -> bool:
    """Add NO_CHANGE to the reason lists in existing tables' comments (metadata only, 4.11). True if run."""
    rejects, out = ensure_table(spark, ns, "rejects"), ensure_table(spark, ns, "corrections_applied")
    if "NO_CHANGE" in column_comment(spark, rejects, "reason_code") and "NO_CHANGE" in table_comment(spark, out):
        return False
    for body in sql_statements("corrections_comments_no_change", ns):
        spark.sql(body)
    return True


def merge(spark: SparkSession, table: str, applied: DataFrame) -> None:
    applied.select(*KEY, "correct_discount_ghs", "reason").createOrReplaceTempView("corrections_to_apply")
    spark.sql(f"""
        MERGE INTO {table} t USING corrections_to_apply c
        ON t.order_id = c.order_id AND t.line_no = c.line_no
        WHEN MATCHED THEN UPDATE SET t.discount_ghs = c.correct_discount_ghs,
                                     t.correction_reason = c.reason""")


def applied_rows(applied: DataFrame, run_id: str, before: int, after: int) -> DataFrame:
    return applied.select(
        *KEY, F.col("discount_before").alias("discount_before_ghs"),
        F.col("correct_discount_ghs").alias("discount_after_ghs"),
        (F.col("correct_discount_ghs") - F.col("discount_before")).alias("discount_change_ghs"),
        "reason", "raised_on", "source_file", "source_row",
        F.lit(before).alias("before_snapshot_id"), F.lit(after).alias("after_snapshot_id"),
        F.lit(run_id).alias("applied_run_id"))


def apply_corrections(spark: SparkSession, path: str, ns: str, run_id: str, step3_snapshot: int) -> dict:
    """Steps 1-6 of the module docstring. Returns counts per outcome plus the verification."""
    table = f"{ns}.order_lines"
    if current_snapshot(spark, table) != step3_snapshot:
        raise CorrectionsStopError(f"{table} is not at the snapshot step 3 wrote ({step3_snapshot}); "
                                   "rerun from order_lines (decision 4.2)")
    classified = freeze(spark, classify(type_corrections(read_corrections_raw(spark, path)), spark.table(table)))
    found = {r.o: r["count"] for r in classified.groupBy(
        F.coalesce("_reason", F.lit("applied")).alias("o")).count().collect()}
    counts = {f"{SOURCE}.{o}": found.pop(o, 0) for o in OUTCOMES}
    if found:
        raise CorrectionsStopError(f"outcome not in OUTCOMES: {found}")
    spark.sql(f"ALTER TABLE {table} CREATE OR REPLACE TAG {TAG} AS OF VERSION {step3_snapshot}")
    sync_comments(spark, ns)
    out = f"{ns}.corrections_applied"
    spark.sql(f"DELETE FROM {out}")                       # 4.11: no stale audit trail if a stop follows
    replace_rejects(spark, ns, [SOURCE], None)
    require_decidable(classified)
    applied = classified.where(F.col("_reason").isNull())
    merge(spark, table, applied)
    after = current_snapshot(spark, table)
    replace_all(applied_rows(applied, run_id, step3_snapshot, after).select(*spark.table(out).columns), out)
    bad = classified.where(F.col("_reason").isNotNull())
    replace_rejects(spark, ns, [SOURCE], reject_frame(bad, SOURCE, F.col("_reason"), F.col("_detail"),
                                                      F.lit(None).cast("string"), run_id, payload=F.col("_payload")))
    counts.update(verify(spark, ns, step3_snapshot, after))
    return counts


def _side(spark: SparkSession, table: str, snapshot: int, others: list[str]) -> DataFrame:
    """Key, discount (d), hash of the other columns (h) and correction_reason (r) at a snapshot.

    A snapshot from before the column was added (Phase 5) has no correction_reason: r is NULL there.
    """
    rows = spark.sql(f"SELECT * FROM {table} VERSION AS OF {snapshot}")
    reason = F.col(REASON) if REASON in rows.columns else F.lit(None).cast("string")
    return rows.select(*KEY, F.col("discount_ghs").alias("d"), F.xxhash64(*others).alias("h"),
                       reason.alias("r"), F.lit(True).alias("present"))


def totals(spark: SparkSession, table: str, version: str) -> dict:
    """Lines, discount and net revenue (quantity * unit_price_ghs - discount_ghs) at a version."""
    r = spark.sql(f"""SELECT count(*) lines, sum(discount_ghs) discount_ghs,
                      sum(quantity * unit_price_ghs - discount_ghs) net_ghs
                      FROM {table} VERSION AS OF {version}""").first()
    return {"lines": r.lines, "discount_ghs": str(r.discount_ghs), "net_ghs": str(r.net_ghs)}


def _diff(b: DataFrame, a: DataFrame) -> dict:
    """Whole-table comparison of the before (b) and after (a) sides, one row per key on each."""
    j = b.alias("b").join(a.alias("a"), KEY, "full_outer")
    return j.agg(
        F.sum((F.col("b.present").isNull() | F.col("a.present").isNull()).cast("int")).alias("rows_only_one_side"),
        F.sum((~F.col("b.h").eqNullSafe(F.col("a.h"))).cast("int")).alias("other_columns_changed"),
        F.sum((~F.col("b.d").eqNullSafe(F.col("a.d"))).cast("int")).alias("lines_changed"),
        F.sum(F.col("a.d") - F.col("b.d")).alias("discount_added")).first().asDict()


def _against_applied(spark: SparkSession, ns: str, b: DataFrame, a: DataFrame, only_run: str | None) -> dict:
    """Every changed line is in corrections_applied, and each applied row matches both sides exactly.

    only_run: compare with that run's rows only (a single-month run, whose MERGE changes only its
    month while corrections_applied keeps the other months' rows).
    """
    applied = spark.table(f"{ns}.corrections_applied")
    if only_run:
        applied = applied.where(F.col("applied_run_id") == only_run)
    changed = b.alias("b").join(a.alias("a"), KEY).where(~F.col("b.d").eqNullSafe(F.col("a.d"))).select(*KEY)
    per_line = (applied.join(b.select(*KEY, F.col("d").alias("bd")), KEY, "left")
                .join(a.select(*KEY, F.col("d").alias("ad")), KEY, "left")
                .where(~F.col("bd").eqNullSafe(F.col("discount_before_ghs"))
                       | ~F.col("ad").eqNullSafe(F.col("discount_after_ghs"))))
    # correction_reason: Finance's reason on each applied line, unchanged on every other line
    expected = (b.select(*KEY, F.col("r").alias("br"))
                .join(applied.select(*KEY, F.col("reason").alias("ar"), F.lit(True).alias("is_applied")), KEY, "left")
                .select(*KEY, F.when(F.col("is_applied"), F.col("ar")).otherwise(F.col("br")).alias("want")))
    reasons = (a.select(*KEY, "r").join(expected, KEY, "full_outer")
               .where(~F.col("r").eqNullSafe(F.col("want"))))
    return {"applied_rows": applied.count(),
            "applied_change_sum": applied.agg(F.sum("discount_change_ghs")).first()[0],
            "changed_not_in_applied": changed.join(applied.select(*KEY), KEY, "left_anti").count(),
            "per_line_mismatches": per_line.count(),
            "reason_mismatches": reasons.count()}


def verify(spark: SparkSession, ns: str, before: int, after: int, only_run: str | None = None) -> dict:
    """Time-travel checks of decisions 4.9 and 4.11; raises CorrectionsStopError when one fails.

    only_run (single-month run, 6.5): applied rows of that run only, and the before totals at
    the month run's own pre-MERGE snapshot instead of the tag, which stays on the full build.
    """
    table = f"{ns}.order_lines"
    others = [c for c in spark.table(table).columns if c not in ("discount_ghs", REASON)]
    b, a = _side(spark, table, before, others), _side(spark, table, after, others)
    dup = sum(side.count() - side.select(*KEY).distinct().count() for side in (b, a))
    promo = F.col("promo_code").isNotNull() & (F.col("promo_code") != "FREEGIFT")
    no_discount = F.col("discount_ghs").isNull() | (F.col("discount_ghs") == 0)
    zero = spark.sql(f"SELECT * FROM {table} VERSION AS OF {after}").where(promo & no_discount).count()
    check = {**_diff(b, a), **_against_applied(spark, ns, b, a, only_run), "duplicate_keys": dup,
             "promo_lines_zero_discount_after": zero}
    failed = [name for name, ok in {
        "rows_only_one_side": check["rows_only_one_side"] == 0,
        "other_columns_changed": check["other_columns_changed"] == 0,
        "duplicate_keys": dup == 0,
        "lines_changed = applied_rows": check["lines_changed"] == check["applied_rows"],
        "changed_not_in_applied": check["changed_not_in_applied"] == 0,
        "per_line_mismatches": check["per_line_mismatches"] == 0,
        "reason_mismatches": check["reason_mismatches"] == 0,
        "discount_added = applied_change_sum": (check["discount_added"] or 0) == (check["applied_change_sum"] or 0),
        "promo_lines_zero_discount_after": zero == 0}.items() if not ok]
    shown = {k: str(v) if v is not None and not isinstance(v, int) else v for k, v in check.items()}
    if failed:
        raise CorrectionsStopError(f"corrections verification failed {failed}: {shown}")
    before_version = str(before) if only_run else f"'{TAG}'"
    return {"verify": shown, "before": totals(spark, table, before_version), "after": totals(spark, table, str(after))}


def read_raw_ids(spark: SparkSession, path: str) -> DataFrame:
    """Independent re-read for reconciliation: (source, source_file, source_row, data_month NULL)."""
    return read_corrections_raw(spark, path).select(
        F.lit(SOURCE).alias("source"), "source_file", "source_row", F.lit(None).cast("string").alias("data_month"))


def curated_ids(spark: SparkSession, ns: str) -> DataFrame:
    return spark.table(f"{ns}.corrections_applied").select(
        F.lit(SOURCE).alias("source"), "source_file", "source_row", F.lit(None).cast("string").alias("data_month"))

