"""Does maintenance compaction keep old months in their own partition spec after partition evolution?

Writes only to a throwaway Iceberg catalog under work/scratch/phase5/testcat (never the lake); each
run uses a new table and drops it with PURGE. Usage (exit 0 = pass):

    spark-submit /home/jovyan/work/tests/check_compaction_keeps_old_spec.py

Why (Phase 5, risk in work/scratch/phase5/DESIGN.md): after REPLACE PARTITION FIELD months -> days,
rewrite_data_files writes its output in the table's current spec unless told otherwise `[med]`. A
month of the old spec with 2+ files would then be re-partitioned by day: history rewritten by
maintenance. The history has such months (33 files over 24 months).

Setup: months(ts); months 2026-01 and 2026-02 written in two commits each (2 files per month);
evolve to days(ts); month 2026-03 written twice under the day spec (2 files on each of 2 days).
Then the compaction that maintain_tables.py runs. Checks:
  1 old months keep the old spec: every file of 2026-01 and 2026-02 has spec 0
  2 old months are compacted: 1 file each (compaction still works on them)
  3 the new month is compacted in the new spec: every file of 2026-03 has the day spec, 1 per day
  4 same rows (count and hash) before and after
"""

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "jobs"))

from pyspark.sql import functions as F  # noqa: E402

import config  # noqa: E402
import lake_files  # noqa: E402
import maintain_tables  # noqa: E402

CATALOG, WAREHOUSE = "p5test", "/home/jovyan/work/scratch/phase5/testcat"


def write(spark, table: str, day: str, n: int) -> None:
    (spark.range(n).withColumn("ts", F.to_timestamp(F.lit(f"{day} 12:00:00")) + F.expr("make_interval(0,0,0,0,0,0,id)"))
     .coalesce(1).writeTo(table).append())


def fingerprint(spark, table: str) -> tuple:
    r = spark.table(table).agg(F.count("*").alias("n"), F.sum(F.xxhash64("id", "ts").cast("decimal(38,0)")).alias("h")).first()
    return r.n, r.h


def run(spark, table: str) -> list[str]:
    spark.sql(f"CREATE TABLE {table} (id BIGINT, ts TIMESTAMP) USING iceberg PARTITIONED BY (months(ts)) "
              f"TBLPROPERTIES ('format-version' = '2')")
    for day in ("2026-01-10", "2026-01-20", "2026-02-10", "2026-02-20"):
        write(spark, table, day, 50)
    spark.sql(f"ALTER TABLE {table} REPLACE PARTITION FIELD months(ts) WITH days(ts)")
    for _ in range(2):
        for day in ("2026-03-10", "2026-03-20"):
            write(spark, table, day, 50)
    before = fingerprint(spark, table)
    print("BEFORE", sorted((f["month"], f["spec_id"]) for f in lake_files.files(spark, table)))
    print("COMPACTION", maintain_tables.compact(spark, table))
    after = lake_files.files(spark, table)
    print("AFTER ", sorted((f["month"], f["spec_id"]) for f in after))
    old = [f for f in after if f["month"] in ("2026-01", "2026-02")]
    new = [f for f in after if f["month"] == "2026-03"]
    checks = {
        "1 old months keep spec 0": {f["spec_id"] for f in old} == {0},
        "2 old months compacted to 1 file each": len(old) == 2,
        "3 new month in the day spec, 1 file per day": {f["spec_id"] for f in new} == {1} and len(new) == 2,
        "4 same rows": fingerprint(spark, table) == before,
    }
    for name, ok in checks.items():
        print(f"{'OK  ' if ok else 'FAIL'} {name}")
    return [n for n, ok in checks.items() if not ok]


def main() -> int:
    spark = config.spark_session("check_compaction_keeps_old_spec")
    spark.conf.set(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
    spark.conf.set(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
    spark.conf.set(f"spark.sql.catalog.{CATALOG}.warehouse", WAREHOUSE)
    table = f"{CATALOG}.db.t_{int(time.time())}"
    try:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.db")
        try:
            fails = run(spark, table)
        except AttributeError as e:                 # before the fix: no compact() to call
            fails = [f"maintain_tables has no compact(): {e}"]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
        spark.stop()
    print("PASS" if not fails else f"FAIL {fails}")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
