"""Proof for tuning fix 4: the events rebuild writes without a shuffle, then compacts to one file per month.

Writes only to a throwaway Iceberg catalog under work/scratch/fix4/testcat (never the lake catalog);
each run uses a new table name and drops it with PURGE at the end. Usage (exit 0 = pass):

    spark-submit /home/jovyan/work/tests/check_events_write_distribution.py

Background (work/scratch/fix4/DESIGN.md): Iceberg's default write distribution for a partitioned
table shuffles all rows by partition before the write (history run 1: 10.0 GB, stage 34). With
the write option distribution-mode=none there is no shuffle, each task writes a file per month it
holds, and a bin-pack compaction (rewrite_data_files) restores one file per month.

Test data: 300 rows over 3 months, in 4 input partitions that each hold all 3 months, so a write
without a shuffle must give more than 3 files. Checks, each printed OK or FAIL:
  1 default unchanged: lake.replace_all(df, t) still gives 1 file per month (other tables keep it).
  2 no shuffle: lake.replace_all(df, t, distribution="none") gives more files than months, with
    the same rows (count and sum of xxhash64(id, event_ts)).
  3 compaction: lake.compact(spark, t) after check 2 gives 1 file per month, same rows.
  4 wired in: load_events.FULL_REBUILD_DISTRIBUTION is "none" (the full events rebuild uses it;
    the month path keeps the default, its data is one month already).
Edge cases: a month with one file is left alone by compaction (min-input-files 2).
"""

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "jobs"))

from pyspark.sql import functions as F  # noqa: E402

import config  # noqa: E402
from common import lake  # noqa: E402
from common.logs import get_logger  # noqa: E402
from steps import load_events  # noqa: E402

log = get_logger("check_events_write_distribution")
CATALOG = "fix4test"
WAREHOUSE = "/home/jovyan/work/scratch/fix4/testcat"
MONTHS, ROWS, INPUT_PARTITIONS = 3, 300, 4


def test_frame(spark):
    """Every input partition holds every month: round-robin over ids, no shuffle."""
    month = (F.col("id") % MONTHS).cast("int")
    return (spark.range(0, ROWS, numPartitions=INPUT_PARTITIONS)
            .withColumn("event_ts", F.make_timestamp(F.lit(2026), month + 1, F.lit(15),
                                                     F.lit(12), F.lit(0), F.lit(0))))


def fingerprint(spark, table: str) -> tuple:
    row = spark.table(table).agg(F.count("*").alias("n"),
                                 F.sum(F.xxhash64("id", "event_ts").cast("decimal(38,0)")).alias("h")).first()
    return row.n, str(row.h)


def files_per_month(spark, table: str) -> dict:
    rows = spark.sql(f"SELECT partition.event_ts_month AS m, count(*) AS n FROM {table}.files GROUP BY 1").collect()
    return {r.m: r.n for r in rows}


def check(n: int, ok: bool, detail: str) -> list[str]:
    log.info("check %d %s %s", n, detail, "OK" if ok else "FAIL")
    return [] if ok else [f"check {n}: {detail}"]


def run_checks(spark, table: str) -> list[str]:
    df = test_frame(spark)
    lake.replace_all(df, table)
    expected = fingerprint(spark, table)
    default = files_per_month(spark, table)
    failures = check(1, len(default) == MONTHS and set(default.values()) == {1}, f"default write files {default}")
    try:
        lake.replace_all(df, table, distribution="none")
        loose = files_per_month(spark, table)
        failures += check(2, sum(loose.values()) > MONTHS and fingerprint(spark, table) == expected,
                          f"no-shuffle write files {loose}, rows {fingerprint(spark, table)} vs {expected}")
    except TypeError as e:
        failures += check(2, False, f"replace_all has no distribution option: {e}")
    try:
        lake.compact(spark, table)
        packed = files_per_month(spark, table)
        failures += check(3, set(packed.values()) == {1} and len(packed) == MONTHS
                          and fingerprint(spark, table) == expected,
                          f"after compaction files {packed}, rows {fingerprint(spark, table)}")
    except AttributeError as e:
        failures += check(3, False, f"no compaction helper: {e}")
    mode = getattr(load_events, "FULL_REBUILD_DISTRIBUTION", None)
    return failures + check(4, mode == "none", f"load_events.FULL_REBUILD_DISTRIBUTION = {mode!r}")


def main() -> int:
    spark = config.spark_session("check_events_write_distribution")
    spark.conf.set(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
    spark.conf.set(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
    spark.conf.set(f"spark.sql.catalog.{CATALOG}.warehouse", WAREHOUSE)
    table = f"{CATALOG}.db.events_{int(time.time())}"
    try:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.db")
        spark.sql(f"CREATE TABLE {table} (id BIGINT, event_ts TIMESTAMP) USING iceberg "
                  f"PARTITIONED BY (months(event_ts)) TBLPROPERTIES ('format-version' = '2')")
        failures = run_checks(spark, table)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
        spark.stop()
    for f in failures:
        log.error("FAIL %s", f)
    log.info("%s: %d failure(s)", "PASS" if not failures else "FAIL", len(failures))
    return 0 if not failures else 1


if __name__ == "__main__":
    sys.exit(main())
