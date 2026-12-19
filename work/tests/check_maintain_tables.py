# suite: no-lake (run by work/run/tests.sh)
"""Integration check of maintain_tables.py on a throwaway table (PHASES.md step 7).

    spark-submit /home/jovyan/work/tests/check_maintain_tables.py      (exit 0 = pass)

Writes only to lake.kk_test.maint: dropped first, and again on a pass (kept on a failure).
Setup, built so that every operation has something to do:
  * table partitioned by months(ts); 7 appends of 4 rows over 2 months -> 7 snapshots, 14 small files
  * tag t1 on the first snapshot (stands for before_corrections, which must survive expiry)
  * two files planted in the table's data folder that no snapshot references: orphan_old (mtime
    48 hours ago, older than ORPHAN_AGE = 24 h) and orphan_new (mtime 1 hour ago, younger)
Scenarios:
  1 dry run: nothing changes (same snapshots, same files), orphan_old is listed as a candidate,
    orphan_new is not
  2 real run: data unchanged (rows and hash of the current table, checked here independently of
    the job's own check); tag t1 still readable with the same rows; snapshots left = the last
    KEEP_SNAPSHOTS ancestors plus the tagged one; fewer current data files; orphan_old deleted,
    orphan_new kept; the result records before and after state for the effect table
"""

import os
import sys
import time
from pathlib import Path

import jobs_path  # noqa: E402,F401  (work/jobs and work/tests on sys.path)

from pyspark.sql import functions as F  # noqa: E402

import config  # noqa: E402
import maintain_tables as mt  # noqa: E402

NS = "lake.kk_test"
TABLE = f"{NS}.maint"
APPENDS = 7


def setup(spark) -> tuple[int, Path]:
    """Create the table, append APPENDS times, tag the first snapshot, plant two orphans."""
    if NS in (config.namespace(ds) for ds in config.NAMESPACES):
        raise RuntimeError(f"{NS} is a real namespace")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NS}")
    spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE")
    spark.sql(f"CREATE TABLE {TABLE} (id BIGINT, ts TIMESTAMP, v STRING) USING iceberg PARTITIONED BY (months(ts))")
    for i in range(APPENDS):
        rows = [(i * 10 + k, f"2026-0{1 + k % 2}-1{k} 10:00:00", f"r{i}-{k}") for k in range(4)]
        (spark.createDataFrame(rows, "id BIGINT, ts STRING, v STRING")
         .withColumn("ts", F.col("ts").cast("timestamp")).writeTo(TABLE).append())
    first = spark.sql(f"SELECT snapshot_id FROM {TABLE}.snapshots ORDER BY committed_at LIMIT 1").first()[0]
    spark.sql(f"ALTER TABLE {TABLE} CREATE TAG t1 AS OF VERSION {first}")
    data_dir = mt.table_dir(spark, TABLE) / "data"
    for name, age in (("orphan_old.parquet", 48 * 3600), ("orphan_new.parquet", 3600)):
        path = data_dir / name
        path.write_bytes(b"not referenced by any snapshot")
        os.utime(path, (time.time() - age, time.time() - age))
    return first, data_dir


def fingerprint(spark, version: str | None = None) -> tuple:
    src = f"{TABLE} VERSION AS OF '{version}'" if version else TABLE
    r = spark.sql(f"SELECT count(*) n, sum(cast(xxhash64(id, ts, v) AS DECIMAL(38,0))) h FROM {src}").first()
    return r.n, str(r.h)


def snapshots(spark) -> set[int]:
    return {r[0] for r in spark.sql(f"SELECT snapshot_id FROM {TABLE}.snapshots").collect()}


def expect(fails: list[str], ok: bool, what: str) -> None:
    print("OK  " if ok else "FAIL", what)
    if not ok:
        fails.append(what)


def dry_run(spark, data_dir: Path, fails: list[str]) -> None:
    before = snapshots(spark)
    result = mt.maintain_table(spark, TABLE, dry_run=True)
    candidates = [p.split("/")[-1] for p in result["orphans"]]
    expect(fails, snapshots(spark) == before, "dry run: snapshots unchanged")
    expect(fails, (data_dir / "orphan_old.parquet").exists(), "dry run: orphan_old still on disk")
    expect(fails, candidates == ["orphan_old.parquet"], f"dry run: orphan candidates {candidates}")
    expect(fails, result["before"]["unreferenced_files"] >= 2, f"unreferenced files counted "
           f"{result['before']['unreferenced_files']} (both planted files, any age)")


def real_run(spark, first: int, data_dir: Path, fails: list[str]) -> None:
    main_before, tag_before = fingerprint(spark), fingerprint(spark, "t1")
    files_before = spark.table(f"{TABLE}.files").count()
    result = mt.maintain_table(spark, TABLE)
    left = snapshots(spark)
    current = spark.sql(f"SELECT snapshot_id FROM {TABLE}.refs WHERE name = 'main'").first()[0]
    expect(fails, fingerprint(spark) == main_before, f"data unchanged {main_before}")
    expect(fails, fingerprint(spark, "t1") == tag_before, f"tag t1 readable and unchanged {tag_before}")
    expect(fails, first in left and current in left, "tagged and current snapshots kept")
    expect(fails, len(left) == mt.KEEP_SNAPSHOTS + 1, f"snapshots left {len(left)} = last {mt.KEEP_SNAPSHOTS} + tag")
    files_after = spark.table(f"{TABLE}.files").count()
    expect(fails, files_after < files_before, f"current data files {files_before} -> {files_after}")
    expect(fails, not (data_dir / "orphan_old.parquet").exists(), "orphan_old deleted")
    expect(fails, (data_dir / "orphan_new.parquet").exists(), "orphan_new (younger than ORPHAN_AGE) kept")
    expect(fails, {"before", "after"} <= set(result) and result["before"]["snapshots"] == APPENDS,
           f"effect recorded: snapshots {result.get('before', {}).get('snapshots')} -> "
           f"{result.get('after', {}).get('snapshots')}")


def main() -> int:
    spark = config.spark_session("check_maintain_tables")
    fails: list[str] = []
    try:
        first, data_dir = setup(spark)
        dry_run(spark, data_dir, fails)
        real_run(spark, first, data_dir, fails)
        if not fails:
            (data_dir / "orphan_new.parquet").unlink(missing_ok=True)
            spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE")
    except Exception as exc:                       # any error is a test failure; table kept
        fails.append(f"{type(exc).__name__}: {str(exc)[:600]}")
    finally:
        spark.stop()
    for f in fails:
        print("FAIL", f)
    print("PASS" if not fails else f"{len(fails)} FAILURES (table kept: {TABLE})")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
