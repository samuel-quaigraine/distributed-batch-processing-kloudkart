"""Load the order-line exports into one curated table, {ns}.order_lines (PHASES.md step 3).

Reads exactly the files the schema gate checked, each with its contract's schema
(ORDERS_V1: customer_id BIGINT; ORDERS_V2: customer_id STRING). Each raw row keeps its id:
(source_file, source_row), the Parquet row index.

Shape (decisions 3.5-3.14):
  * customer_id: text; V1 integers cast unchanged, V2 kept as delivered (F-09, A9).
  * order_ts: the order's earliest purchase-event time from {ns}.events (F-02, 3.3-3.4).
    The delivered value stays in order_ts_raw; order_ts_rule says which rule applied:
      PURCHASE_EVENT           |raw - event| <= 2 min (web, whatsapp, unshifted app)
      ORDER_TS_APP_PLUS_1H     app, event time in [SHIFT_START, SHIFT_END), raw - event = 60 +- 2 min
      ORDER_TS_FALLBACK_RANGE  no purchase event; app with raw - 1 h in the shift range: raw - 1 h
      ORDER_TS_RAW_NO_EVENT    no purchase event otherwise: raw kept
    A line with a purchase event that fits neither of the first two stops the run (3.6).
  * money: DECIMAL(12,2) cedis as delivered; no stored net revenue (3.10). All statuses kept.

Each raw row gets exactly one outcome, the first that applies:
  1. INVALID_VALUE       order_id, line_no, order_ts or exported_at is NULL (0 in the profile)
  2. REEXPORT_DUPLICATE  an older valid copy of (order_id, line_no) (F-01): the copy with the
                         latest exported_at is kept. Two valid copies with the same exported_at
                         stop the run (3.1): nothing says which is current.
  3. OUT_OF_HISTORY      corrected order_ts outside the history (0 in the profile)
  4. kept                written to {ns}.order_lines
Stops before any write: export tie, unexplained time gap, promo code not in promotions
other than NON_PROMOTION_CODES (3.12). Products missing from the catalogue are counted only.
The stop rules look at every valid raw copy, superseded ones included: an unexplained gap
or an unknown code in an older export is still news (review 2026-12-15, kept on purpose).
Ranking runs before OUT_OF_HISTORY, so if copies of one line disagreed on the corrected
time, the older copy would be REEXPORT_DUPLICATE even if only it were inside the history;
copies share one order_id and so one purchase time, which makes that unreachable here.
Rerun-safe: the table is replaced whole and the source's rejects are replaced; a single-month
run replaces only that month of both (6.2, 6.4).
"""

from functools import reduce

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

import config
import schemas
from common.lake import ensure_table, reject_frame, replace_all, replace_range, replace_rejects, require_no_shrink
from steps import change_request

SOURCE = "order_lines"                                   # rejects.source value
RAW_SCHEMAS = {"ORDERS_V1": schemas.ORDERS_V1, "ORDERS_V2": schemas.ORDERS_V2}
SCHEMA_VERSION = {"ORDERS_V1": 1, "ORDERS_V2": 2}
NON_PROMOTION_CODES = ["FREEGIFT"]   # giveaway lines, not a promotion (data_findings.md decoys)

# F-02 (work/reports/order_ts_shift_history.json): app orders whose real time falls in
# [SHIFT_START, SHIFT_END) were recorded 60 minutes late; all other gaps are 0-1 minute.
SHIFT_START, SHIFT_END = "2025-03-01 00:00:00", "2026-05-01 00:00:00"
SHIFT_SECONDS = 3600
TOLERANCE_SECONDS = 120                                  # decision 3.5: 2 minutes either way

RAW_FIELDS = ["order_id", "line_no", "customer_id", "product_id", "quantity", "unit_price_ghs",
              "discount_ghs", "promo_code", "order_ts", "channel", "city", "status", "exported_at"]


class OrderLinesStopError(RuntimeError):
    """A rule says the data is outside what the pipeline can decide alone. Nothing written."""


def _ts(value: str) -> Column:
    return F.lit(value).cast("timestamp")


def _in_shift_range(ts: Column) -> Column:
    return (ts >= _ts(SHIFT_START)) & (ts < _ts(SHIFT_END))


def _raw(spark: SparkSession, contract: str, paths: list[str], raw_range: tuple | None) -> DataFrame:
    """One contract's exports with the explicit schema; rows with raw order_ts in [low, high) if given."""
    df = spark.read.schema(RAW_SCHEMAS[contract]).parquet(*paths)
    if raw_range is None:
        return df
    low, high = (F.lit(t).cast("timestamp_ntz") for t in raw_range)   # raw order_ts is TIMESTAMP_NTZ
    return df.where((F.col("order_ts") >= low) & (F.col("order_ts") < high))


def read_exports(spark: SparkSession, files: dict[str, list[str]], raw_range: tuple | None = None) -> DataFrame:
    """files: {contract: [paths]}. Raw rows in the curated shape (before order_ts is set)."""
    frames = [_raw(spark, contract, paths, raw_range).select(
        "order_id", "line_no", F.col("customer_id").cast("string").alias("customer_id"),
        "product_id", "quantity", "unit_price_ghs", "discount_ghs", "promo_code",
        # TIMESTAMP_NTZ -> TIMESTAMP keeps the clock time (session time zone is UTC, A7).
        F.col("order_ts").cast("timestamp").alias("order_ts_raw"), "channel", "city", "status",
        F.col("exported_at").cast("timestamp").alias("exported_at"),
        F.lit(SCHEMA_VERSION[contract]).alias("schema_version"),
        F.col("_metadata.file_path").alias("source_file"),
        F.col("_metadata.row_index").alias("source_row"))
        for contract, paths in sorted(files.items()) if paths]
    return reduce(DataFrame.unionByName, frames)


def purchase_times(events: DataFrame) -> DataFrame:
    """One row per order_id: earliest and latest purchase-event time and event count (3.4)."""
    return (events.where((F.col("event_type") == "purchase") & F.col("order_id").isNotNull())
            .groupBy("order_id")
            .agg(F.min("event_ts").alias("_purchase_ts"), F.max("event_ts").alias("_purchase_ts_last"),
                 F.count("*").alias("_purchase_events")))


def _time_rule(df: DataFrame) -> DataFrame:
    """Add _gap_s, order_ts_rule (NULL = unexplained gap) and order_ts."""
    has_event = F.col("_purchase_ts").isNotNull()
    gap = F.col("_gap_s")
    shifted = ((F.col("channel") == "app") & _in_shift_range(F.col("_purchase_ts"))
               & (F.abs(gap - SHIFT_SECONDS) <= TOLERANCE_SECONDS))
    raw_minus_1h = F.col("order_ts_raw") - F.expr("INTERVAL 1 HOUR")
    fallback = (F.col("channel") == "app") & _in_shift_range(raw_minus_1h)
    rule = (F.when(has_event & (F.abs(gap) <= TOLERANCE_SECONDS), "PURCHASE_EVENT")
            .when(has_event & shifted, "ORDER_TS_APP_PLUS_1H")
            .when(has_event, F.lit(None).cast("string"))
            .when(F.col("order_ts_raw").isNull(), F.lit(None).cast("string"))
            .when(fallback, "ORDER_TS_FALLBACK_RANGE")
            .otherwise("ORDER_TS_RAW_NO_EVENT"))
    return (df.withColumn("_gap_s", F.col("order_ts_raw").cast("long") - F.col("_purchase_ts").cast("long"))
            .withColumn("order_ts_rule", rule)
            .withColumn("order_ts", F.when(F.col("order_ts_rule").isin("PURCHASE_EVENT", "ORDER_TS_APP_PLUS_1H"),
                                           F.col("_purchase_ts"))
                        .when(F.col("order_ts_rule") == "ORDER_TS_FALLBACK_RANGE", raw_minus_1h)
                        .when(F.col("order_ts_rule") == "ORDER_TS_RAW_NO_EVENT", F.col("order_ts_raw"))))


def classify(lines: DataFrame, purchases: DataFrame) -> DataFrame:
    """Add order_ts, order_ts_rule, _reason (NULL = kept), _detail, _tie and data_month."""
    invalid = (F.col("order_id").isNull() | F.col("line_no").isNull()
               | F.col("order_ts_raw").isNull() | F.col("exported_at").isNull())
    key = ["order_id", "line_no", "_invalid"]
    latest = Window.partitionBy(*key).orderBy(F.col("exported_at").desc(),
                                              F.col("source_file").desc(), F.col("source_row").desc())
    same_export = Window.partitionBy(*key, "exported_at")
    winner = F.concat_ws(":", F.first("source_file").over(latest), F.first("source_row").over(latest).cast("string"))
    status_change = F.concat_ws("->", F.col("status"), F.first("status").over(latest))
    in_history = (F.col("order_ts") >= _ts(config.HISTORY_START)) & (F.col("order_ts") < _ts(config.HISTORY_END_EXCLUSIVE))
    df = (_time_rule(lines.join(purchases, "order_id", "left"))
          .withColumn("_invalid", invalid)
          .withColumn("_copy", F.when(F.col("_invalid"), 1).otherwise(F.row_number().over(latest)))
          .withColumn("_tie", ~F.col("_invalid") & (F.count("*").over(same_export) > 1)))
    reason = (F.when(F.col("_invalid"), "INVALID_VALUE")
              .when(F.col("_copy") > 1, "REEXPORT_DUPLICATE")
              .when(F.col("order_ts").isNotNull() & ~in_history, "OUT_OF_HISTORY"))
    null_cols = F.concat_ws(", ", *[F.when(F.col(c).isNull(), F.lit(name)) for c, name in
                                    (("order_id", "order_id"), ("line_no", "line_no"),
                                     ("order_ts_raw", "order_ts"), ("exported_at", "exported_at"))])
    detail = (F.when(F.col("_invalid"), F.concat(F.lit("NULL: "), null_cols))
              .when(F.col("_copy") > 1, F.concat(F.lit("superseded by "), winner, F.lit("; status "), status_change))
              .when(F.col("order_ts").isNotNull() & ~in_history,
                    F.concat(F.lit("order_ts "), F.col("order_ts").cast("string"), F.lit(" outside the history"))))
    return (df.withColumn("_reason", reason).withColumn("_detail", detail)
            .withColumn("data_month", F.date_format(F.coalesce("order_ts", "order_ts_raw"), "yyyy-MM")))


def _stop_if_any(df: DataFrame, what: str, cols: list[str]) -> None:
    sample = df.select(*cols).limit(10).collect()
    if sample:
        raise OrderLinesStopError(f"{what} (first {len(sample)} rows {cols}): {[tuple(r) for r in sample]}")


def require_decidable(classified: DataFrame, promo_codes: list[str]) -> None:
    """Stop before any write on an export tie, an unexplained time gap or an unknown code."""
    _stop_if_any(classified.where("_tie"), "valid copies of a line share one exported_at (3.1)",
                 ["order_id", "line_no", "exported_at", "source_file"])
    _stop_if_any(classified.where(~F.col("_invalid") & F.col("order_ts_rule").isNull()),
                 "order_ts differs from the purchase event by an unexplained gap (3.6)",
                 ["order_id", "channel", "order_ts_raw", "_purchase_ts", "_gap_s"])
    known = promo_codes + NON_PROMOTION_CODES
    _stop_if_any(classified.where(F.col("promo_code").isNotNull() & ~F.col("promo_code").isin(known))
                 .select("promo_code").distinct(), "promo code not in promotions (3.12)", ["promo_code"])


def _rejects(classified: DataFrame, run_id: str) -> DataFrame:
    """Rejected rows; payload = the raw fields as delivered (customer_id as text)."""
    raw = [F.col("order_ts_raw").alias("order_ts") if c == "order_ts" else F.col(c) for c in RAW_FIELDS]
    return reject_frame(classified.where(F.col("_reason").isNotNull()), SOURCE, F.col("_reason"),
                        F.col("_detail"), F.col("data_month"), run_id, payload=F.to_json(F.struct(*raw)))


def outcome_counts(classified: DataFrame, products: DataFrame) -> dict:
    """Counts per outcome and per time rule (kept rows), plus products missing from the catalogue."""
    kept = classified.where(F.col("_reason").isNull())
    out = {f"{SOURCE}.{r.o}": r["count"] for r in classified.groupBy(
        F.coalesce("_reason", F.lit("kept")).alias("o")).count().collect()}
    out.update({f"rule.{r.order_ts_rule}": r["count"] for r in kept.groupBy("order_ts_rule").count().collect()})
    out["orders"] = kept.select("order_id").distinct().count()
    out["product_not_in_catalogue"] = kept.join(products, "product_id", "left_anti").count()
    return out


def _events_for(spark: SparkSession, ns: str, month: dict | None) -> DataFrame:
    events = spark.table(f"{ns}.events")
    if month is None:
        return events
    low, high = (F.lit(t).cast("timestamp") for t in month["purchase_range"])
    return events.where((F.col("event_ts") >= low) & (F.col("event_ts") < high))


def load_order_lines(spark: SparkSession, files: dict[str, list[str]], ns: str, run_id: str,
                     month: dict | None = None) -> dict:
    """files: {contract: [paths]} from the gate. Returns counts per outcome and rule.

    month (single-month reprocess, 6.4): {"month", "bounds", "raw_range", "purchase_range"} from
    steps/month_scope. Only lines with raw order_ts in raw_range are read, purchase times come
    from events in purchase_range, the same rules run, and only lines whose corrected month is
    the month are written, replacing that month and its order-line rejects. Counts are for the month.
    """
    lines = read_exports(spark, files, month["raw_range"] if month else None)
    classified = classify(lines, purchase_times(_events_for(spark, ns, month))).persist()
    try:
        codes = [r.promo_code for r in spark.table(f"{ns}.promotions").select("promo_code").collect()
                 if r.promo_code is not None]          # a NULL in isin() would hide every unknown code
        require_decidable(classified, codes)
        table = ensure_table(spark, ns, "order_lines")
        change_request.add_correction_reason(spark, ns)            # Phase 5, decision 5.4
        scope = classified.where(F.col("data_month") == month["month"]) if month else classified
        kept = (scope.where(F.col("_reason").isNull()).withColumn("loaded_run_id", F.lit(run_id))
                .withColumn("correction_reason", F.lit(None).cast("string")))   # set by the corrections step
        if month:
            require_no_shrink(spark, table, "order_ts", *month["bounds"], kept.count(), month.get("allow_shrink", False))
            replace_range(kept.select(*spark.table(table).columns), table, "order_ts", *month["bounds"])
        else:
            replace_all(kept.select(*spark.table(table).columns), table)
        replace_rejects(spark, ns, [SOURCE], _rejects(scope, run_id), month["month"] if month else None)
        counts = outcome_counts(scope, spark.table(f"{ns}.products").select("product_id"))
    finally:
        classified.unpersist()
    return counts


def read_raw_ids(spark: SparkSession, files: dict[str, list[str]], raw_range: tuple | None = None) -> DataFrame:
    """Independent re-read for reconciliation: (source, source_file, source_row) only.

    Reads file metadata and none of the loader's classification, so the per-file raw
    counts do not come from the rows the loader produced (decision 3.8). raw_range: the
    month run's filter on the raw order time (6.6).
    """
    frames = [_raw(spark, contract, paths, raw_range).select(
        F.lit(SOURCE).alias("source"), F.col("_metadata.file_path").alias("source_file"),
        F.col("_metadata.row_index").alias("source_row"))
        for contract, paths in sorted(files.items()) if paths]
    return reduce(DataFrame.unionByName, frames)


def curated_ids(spark: SparkSession, ns: str) -> DataFrame:
    return spark.table(f"{ns}.order_lines").select(F.lit(SOURCE).alias("source"), "source_file", "source_row")


def month_report(spark: SparkSession, ns: str) -> dict:
    """Curated lines per corrected month, and lines whose corrected month differs from the raw one."""
    t = spark.table(f"{ns}.order_lines")
    per_month = {r.m: r["count"] for r in t.groupBy(F.date_format("order_ts", "yyyy-MM").alias("m")).count().collect()}
    moved = t.where(F.date_format("order_ts", "yyyy-MM") != F.date_format("order_ts_raw", "yyyy-MM")).count()
    return {"curated_per_month": dict(sorted(per_month.items())), "lines_moved_month": moved}


def files_by_contract(checked: list) -> dict[str, list[str]]:
    """Gate results -> {'ORDERS_V1': [paths], 'ORDERS_V2': [paths]}, sorted."""
    return {c: sorted(x.path for x in checked if x.source == SOURCE and x.contract == c) for c in RAW_SCHEMAS}
