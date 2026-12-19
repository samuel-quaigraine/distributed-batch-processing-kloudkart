# suite: no-lake (run by work/run/tests.sh)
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
Added 2026-12-18 (Phase 7, A4; evidence/phase7_two_spec_compaction_probe.txt): month 2025-12 is written once
(a single-file old month) in the setup above, and a second table is evolved with only old-spec files.
  5 a single-file old month is not rewritten (its file path is unchanged). Before: FAIL, every old
    file was rewritten (one call over all old months plans them as one group)
  6 an evolved table whose files are all in the old spec keeps them in the old spec. Before: FAIL,
    compact() took its one-spec path and wrote them into the day spec
"""

import sys
import time

import jobs_path  # noqa: E402,F401  (work/jobs and work/tests on sys.path)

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
    for day in ("2025-12-10", "2026-01-10", "2026-01-20", "2026-02-10", "2026-02-20"):
        write(spark, table, day, 50)
    spark.sql(f"ALTER TABLE {table} REPLACE PARTITION FIELD months(ts) WITH days(ts)")
    for _ in range(2):
        for day in ("2026-03-10", "2026-03-20"):
            write(spark, table, day, 50)
    before = fingerprint(spark, table)
    single_before = {f["file_path"] for f in lake_files.files(spark, table) if f["month"] == "2025-12"}
    print("BEFORE", sorted((f["month"], f["spec_id"]) for f in lake_files.files(spark, table)))
    print("COMPACTION", maintain_tables.compact(spark, table))
    after = lake_files.files(spark, table)
    print("AFTER ", sorted((f["month"], f["spec_id"]) for f in after))
    old = [f for f in after if f["month"] in ("2026-01", "2026-02")]
    single_after = {f["file_path"] for f in after if f["month"] == "2025-12"}
    new = [f for f in after if f["month"] == "2026-03"]
    checks = {
        "1 old months keep spec 0": {f["spec_id"] for f in old} == {0},
        "2 old months compacted to 1 file each": len(old) == 2,
        "3 new month in the day spec, 1 file per day": {f["spec_id"] for f in new} == {1} and len(new) == 2,
        "4 same rows": fingerprint(spark, table) == before,
        "5 single-file old month not rewritten": single_after == single_before and len(single_before) == 1,
    }
    for name, ok in checks.items():
        print(f"{'OK  ' if ok else 'FAIL'} {name}")
    return [n for n, ok in checks.items() if not ok]


def run_unpartitioned(spark, table: str) -> list[str]:
    """Check 7 (added 2026-12-19, INC-006): an unpartitioned table has no `partition` column in its
    files table; compact() must still bin-pack it (it failed with KEY_NOT_EXISTS before the fix)."""
    spark.sql(f"CREATE TABLE {table} (id BIGINT, ts TIMESTAMP) USING iceberg TBLPROPERTIES ('format-version' = '2')")
    for day in ("2026-01-10", "2026-01-20"):
        write(spark, table, day, 50)
    before = fingerprint(spark, table)
    try:
        maintain_tables.compact(spark, table)
    except Exception as exc:                       # any failure here is the bug under test
        print(f"FAIL 7 unpartitioned table compacts: {type(exc).__name__}: {str(exc)[:120]}")
        return ["7 unpartitioned table compacts"]
    n = spark.table(f"{table}.files").count()
    ok = n == 1 and fingerprint(spark, table) == before
    print(f"{'OK  ' if ok else 'FAIL'} 7 unpartitioned table compacts: {n} file(s), rows unchanged {fingerprint(spark, table) == before}")
    return [] if ok else ["7 unpartitioned table compacts"]


def run_old_only(spark, table: str) -> list[str]:
    """Check 6: evolved, but every file still in the old spec (maintenance right after the ALTER)."""
    spark.sql(f"CREATE TABLE {table} (id BIGINT, ts TIMESTAMP) USING iceberg PARTITIONED BY (months(ts)) "
              f"TBLPROPERTIES ('format-version' = '2')")
    for day in ("2026-01-10", "2026-01-20"):
        write(spark, table, day, 50)
    spark.sql(f"ALTER TABLE {table} REPLACE PARTITION FIELD months(ts) WITH days(ts)")
    before = fingerprint(spark, table)
    maintain_tables.compact(spark, table)
    after = lake_files.files(spark, table)
    ok = {f["spec_id"] for f in after} == {0} and len(after) == 1 and fingerprint(spark, table) == before
    print(f"{'OK  ' if ok else 'FAIL'} 6 old-spec-only table stays in spec 0: {sorted((f['month'], f['spec_id']) for f in after)}")
    return [] if ok else ["6 old-spec-only table stays in spec 0"]


def main() -> int:
    spark = config.spark_session("check_compaction_keeps_old_spec")
    spark.conf.set(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
    spark.conf.set(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
    spark.conf.set(f"spark.sql.catalog.{CATALOG}.warehouse", WAREHOUSE)
    table = f"{CATALOG}.db.t_{int(time.time())}"
    table_old = f"{table}_old_only"
    table_flat = f"{table}_flat"
    try:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.db")
        try:
            fails = run(spark, table) + run_old_only(spark, table_old) + run_unpartitioned(spark, table_flat)
        except AttributeError as e:                 # before the fix: no compact() to call
            fails = [f"maintain_tables has no compact(): {e}"]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
        spark.sql(f"DROP TABLE IF EXISTS {table_old} PURGE")
        spark.sql(f"DROP TABLE IF EXISTS {table_flat} PURGE")
        spark.stop()
    print("PASS" if not fails else f"FAIL {fails}")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
