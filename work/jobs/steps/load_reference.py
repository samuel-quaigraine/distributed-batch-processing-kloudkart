"""Load the reference data: products (Parquet) and promotions (CSV) into curated tables.

Both are small and reloaded whole on every run (one atomic overwrite each), so a rerun
gives the same tables. Rules:
  * products: product_id must be present and unique, or the run stops (nothing to
    choose between; a duplicated key would multiply every joined event and line).
  * promotions: read as text first (schemas.PROMOTIONS_RAW) so a bad value is seen,
    not silently turned into NULL. A row whose code, category, discount or window
    does not parse, or whose window does not end after it starts, is rejected
    INVALID_VALUE with the failed checks named. A duplicated promo_code stops the run.
Times: promotion windows are marketing local time; Ghana is UTC all year (no daylight
saving), and the session time zone is UTC, so the parsed TIMESTAMP is the UTC instant.
"""

from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

import schemas
from common.lake import ensure_table, reject_frame, replace_all, replace_rejects

PROMO_TIME_FORMAT = "yyyy-MM-dd HH:mm"   # as written in promotions.csv (profiling)


def _require_unique(df: DataFrame, key: str, what: str) -> None:
    bad = df.groupBy(key).count().where(F.col(key).isNull() | (F.col("count") > 1)).limit(5).collect()
    if bad:
        raise ValueError(f"{what}: {key} missing or duplicated, e.g. {[r.asDict() for r in bad]}")


def load_products(spark: SparkSession, path: Path, ns: str, run_id: str) -> dict:
    raw = (spark.read.schema(schemas.PRODUCTS).parquet(str(path))
           .withColumn("source_file", F.col("_metadata.file_path")))
    _require_unique(raw, "product_id", "products")
    table = ensure_table(spark, ns, "products")
    replace_all(raw.withColumn("loaded_run_id", F.lit(run_id)).select(*spark.table(table).columns), table)
    raw_rows = raw.count()
    return {"source": "products", "raw": raw_rows, "curated": spark.table(table).count(), "rejected": 0}


def _promotion_checks(typed: DataFrame) -> Column:
    """Names of the failed checks, joined; empty string when the row is valid."""
    checks = {
        "promo_code missing": F.col("promo_code").isNull(),
        "category missing": F.col("category").isNull(),
        "hero_product_id not an integer": F.col("hero_product_id").isNull(),
        "discount_pct not an integer": F.col("discount_pct").isNull(),
        "starts_at not a time": F.col("starts_at").isNull(),
        "ends_at not a time": F.col("ends_at").isNull(),
        "window does not end after it starts": F.col("ends_at") <= F.col("starts_at"),
    }
    return F.concat_ws("; ", *[F.when(cond, F.lit(name)) for name, cond in checks.items()])


def read_promotions_raw(spark: SparkSession, path: Path) -> DataFrame:
    """CSV as text, numbered in file order (one small file is read as one partition)."""
    raw = (spark.read.schema(schemas.PROMOTIONS_RAW).option("header", "true")
           .option("mode", "FAILFAST").csv(str(path)))
    if raw.rdd.getNumPartitions() != 1:
        raise RuntimeError("promotions.csv split into several partitions; row numbers would not follow the file")
    return (raw.withColumn("source_file", F.col("_metadata.file_path"))
            .withColumn("source_row", F.monotonically_increasing_id()))


def load_promotions(spark: SparkSession, path: Path, ns: str, run_id: str) -> dict:
    raw = read_promotions_raw(spark, path).cache()
    typed = raw.select(
        "promo_code", "promo_name", "category",
        F.col("hero_product_id").try_cast("int").alias("hero_product_id"),
        F.col("discount_pct").try_cast("int").alias("discount_pct"),
        F.try_to_timestamp("starts_at_local", F.lit(PROMO_TIME_FORMAT)).alias("starts_at"),
        F.try_to_timestamp("ends_at_local", F.lit(PROMO_TIME_FORMAT)).alias("ends_at"),
        "source_file", "source_row")
    checked = typed.withColumn("failed", _promotion_checks(typed))
    good = checked.where(F.col("failed") == "").drop("failed")
    _require_unique(good, "promo_code", "promotions")
    curated = good.withColumn(
        "window_minutes",
        ((F.unix_timestamp("ends_at") - F.unix_timestamp("starts_at")) / 60).cast("int"),
    ).withColumn("loaded_run_id", F.lit(run_id))
    bad_keys = checked.where(F.col("failed") != "").select("source_row", "failed")
    rejects = None
    if bad_keys.limit(1).count():
        rejects = reject_frame(raw.join(bad_keys.withColumnRenamed("failed", "_detail"), "source_row"),
                               "promotions", "INVALID_VALUE", F.col("_detail"),
                               F.lit(None).cast("string"), run_id)
    table = ensure_table(spark, ns, "promotions")
    replace_all(curated.select(*spark.table(table).columns), table)
    replace_rejects(spark, ns, ["promotions"], rejects)
    result = {"source": "promotions", "raw": raw.count(), "curated": spark.table(table).count(),
              "rejected": bad_keys.count()}
    raw.unpersist()
    return result
