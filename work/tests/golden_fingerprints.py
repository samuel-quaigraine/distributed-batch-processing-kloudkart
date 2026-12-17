"""Golden fingerprints of the curated tables: what "identical results" means during the redesign.

Shared by golden_snapshot.py (capture, once, at tag pre-redesign) and check_golden.py (compare).
Per table and group: row count plus three hash sums, each sum(cast(xxhash64(...) as decimal(38,0)))
(decimal because Spark 4 ANSI mode raises on bigint overflow):
  business  every column except run-specific ones (VOLATILE) and raw-row identity (LINEAGE, DETAIL)
  lineage   the raw-row identity (source_file, source_row); after the redesign stores file_id and
            row_index instead, source_file is looked up in {ns}.source_files, so the sum compares
  detail    rejects.reason_detail, which names the kept copy's file and row for repeats
Groups: events by month of event_ts; order_lines and orders (distinct order_id) by month of order_ts;
rejects by source|reason_code|data_month; corrections_applied by month of its line; the small tables whole.
promo_performance is kept whole, every row, sorted by promo_code (stable columns only).
Edge cases: a NULL in a hashed column hashes as a constant, so NULLs are compared too; a table that is
missing on either side fails the comparison instead of being skipped.
"""

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

VOLATILE = {"loaded_run_id", "run_id", "rejected_at", "applied_run_id", "before_snapshot_id",
            "after_snapshot_id", "events_snapshot_id", "order_lines_snapshot_id"}
LINEAGE = {"source_file", "source_row", "file_id", "row_index", "raw_key"}
DETAIL = {"reason_detail"}
WHOLE = ("promo_windows", "promotions", "products")


def _hash_sum(cols: list) -> Column:
    if not cols:
        return F.lit(None).cast("decimal(38,0)")
    return F.sum(F.xxhash64(*cols).cast("decimal(38,0)"))


def with_lineage(spark: SparkSession, ns: str, df: DataFrame) -> DataFrame:
    """Add _lf/_lr = raw file path and row, from source_file/source_row or, after the redesign,
    from file_id/row_index through {ns}.source_files."""
    if "source_file" in df.columns:
        row = F.col("source_row") if "source_row" in df.columns else F.lit(None).cast("bigint")
        return df.withColumn("_lf", F.col("source_file")).withColumn("_lr", row)
    if "file_id" in df.columns:
        files = spark.table(f"{ns}.source_files").select("file_id", F.col("source_file").alias("_lf"))
        return df.join(F.broadcast(files), "file_id", "left").withColumn("_lr", F.col("row_index"))
    return df.withColumn("_lf", F.lit(None).cast("string")).withColumn("_lr", F.lit(None).cast("bigint"))


def grouped(spark: SparkSession, ns: str, df: DataFrame, key: Column, exclude: frozenset = frozenset()) -> dict:
    """{group: {n, business, lineage, detail}} with every value as text; exclude: helper columns."""
    business = [c for c in df.columns if c not in VOLATILE | LINEAGE | DETAIL | exclude]
    detail = [c for c in df.columns if c in DETAIL]
    framed = with_lineage(spark, ns, df)
    rows = (framed.groupBy(key.alias("k"))
            .agg(F.count(F.lit(1)).alias("n"), _hash_sum(business).alias("b"),
                 _hash_sum(["_lf", "_lr"]).alias("l"), _hash_sum(detail).alias("d"))
            .collect())
    return {str(r.k): {"n": r.n, "business": str(r.b), "lineage": str(r.l), "detail": str(r.d)} for r in rows}


def month(col: str) -> Column:
    return F.date_format(col, "yyyy-MM")


def fingerprints(spark: SparkSession, ns: str) -> dict:
    t = lambda name: spark.table(f"{ns}.{name}")   # noqa: E731
    lines = t("order_lines")
    out = {"events": grouped(spark, ns, t("events"), month("event_ts")),
           "order_lines": grouped(spark, ns, lines, month("order_ts")),
           "rejects": grouped(spark, ns, t("rejects"),
                              F.concat_ws("|", "source", "reason_code", F.coalesce("data_month", F.lit("none"))))}
    orders = lines.groupBy(month("order_ts").alias("k")).agg(F.countDistinct("order_id").alias("n")).collect()
    out["orders"] = {r.k: {"n": r.n} for r in orders}
    applied = t("corrections_applied")
    line_month = lines.select("order_id", "line_no", month("order_ts").alias("_m"))
    joined = applied.join(line_month, ["order_id", "line_no"], "left")
    out["corrections_applied"] = grouped(spark, ns, joined, F.coalesce(F.col("_m"), F.lit("no_line")),
                                          frozenset({"_m"}))
    for name in WHOLE:
        out[name] = grouped(spark, ns, t(name), F.lit("all"))
    return out


def promo_rows(spark: SparkSession, ns: str) -> list[dict]:
    """promo_performance, every row, stable columns only, values as text, sorted by promo_code."""
    df = spark.table(f"{ns}.promo_performance")
    cols = [c for c in df.columns if c not in VOLATILE]
    return [{c: (None if r[c] is None else str(r[c])) for c in cols}
            for r in df.select(*cols).orderBy("promo_code").collect()]
