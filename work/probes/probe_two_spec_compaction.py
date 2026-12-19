"""Probe: why does maintenance rewrite single-file old months once a table has two partition specs? (Phase 7, A4)

Writes only to a throwaway Iceberg catalog under work/scratch/phase7/probecat (never the lake); each table
is dropped with PURGE. Usage (prints its findings; exit 0 = the probe ran):

    spark-submit /home/jovyan/work/probes/probe_two_spec_compaction.py

Known (runtime_report.md, "Mid-lab change: maintenance with two partition specs"): on the history, the
month-spec compaction rewrote all 32 old files into 27, months that already had one file included; in
Phase 3 (one spec) single-file months were left alone. Cause was a [guess].

Hypothesis H (written before running): with output-spec-id set to the old spec while the table's default
spec is the new one, Iceberg plans the file groups by the partition of the table's default spec, not of
each file's own spec. Old files then have no day value, fall into one group together, that group has
>= min-input-files files, and every old file is rewritten.

Same data in two tables: months 2025-11, 2025-12, 2026-01 with one file each, 2026-02 with two files.
  T1 one spec (months) -> maintain_tables.compact()
  T2 months, then REPLACE PARTITION FIELD months -> days, then maintain_tables.compact()
  T3 as T2, but rewrite_data_files called once per old month (where = that month), output-spec-id 0
  T4 as T2, plus two day-spec files on 2026-03-10 (both specs hold files: compact()'s two-spec path)
Per table: the old months whose files changed (rewritten), and the files per month after.
H predicts: T1 rewrites only 2026-02; T2 rewrites all four months; T3 rewrites only 2026-02; T4 rewrites
all four old months (and 2026-03).
Run 1 (2026-12-18) found more than H: in T2, with only old-spec files, compact() took its one-spec path
and wrote every old month into the day spec (specs after [1]). T4 was added for the two-spec path.
"""

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
import jobs_path  # noqa: E402,F401  (work/jobs and work/tests on sys.path)

from pyspark.sql import functions as F  # noqa: E402

import config  # noqa: E402
import lake_files  # noqa: E402
import maintain_tables  # noqa: E402

CATALOG, WAREHOUSE = "p7probe", "/home/jovyan/work/scratch/phase7/probecat"
FILES = (("2025-11-10", 1), ("2025-12-10", 1), ("2026-01-10", 1), ("2026-02-10", 2))


def build(spark, table: str, evolve: bool, new_files: int = 0) -> None:
    spark.sql(f"CREATE TABLE {table} (id BIGINT, ts TIMESTAMP) USING iceberg PARTITIONED BY (months(ts)) "
              f"TBLPROPERTIES ('format-version' = '2')")
    for day, n_files in FILES:
        for _ in range(n_files):
            (spark.range(50).withColumn("ts", F.to_timestamp(F.lit(f"{day} 12:00:00")))
             .coalesce(1).writeTo(table).append())
    if evolve:
        spark.sql(f"ALTER TABLE {table} REPLACE PARTITION FIELD months(ts) WITH days(ts)")
    for _ in range(new_files):
        (spark.range(50).withColumn("ts", F.to_timestamp(F.lit("2026-03-10 12:00:00")))
         .coalesce(1).writeTo(table).append())


def per_month_rewrite(spark, table: str) -> list[dict]:
    """T3: one rewrite_data_files call per old month, into the old spec."""
    out = []
    for day, _ in FILES:
        month = day[:7]
        where = f"ts >= TIMESTAMP '{month}-01 00:00:00' AND ts <= TIMESTAMP '{month}-28 23:59:59'"   # data is on day 10
        out += maintain_tables._rewrite(spark, table, where, 0)
    return out


def observe(spark, table: str, label: str, compact) -> None:
    before = {f["file_path"]: f["month"] for f in lake_files.files(spark, table)}
    result = compact(spark, table)
    after = lake_files.files(spark, table)
    kept = {f["file_path"] for f in after} & set(before)
    rewritten = sorted({m for p, m in before.items() if p not in kept})
    per_month = {}
    for f in after:
        per_month[f["month"]] = per_month.get(f["month"], 0) + 1
    print(f"{label}: months rewritten {rewritten}; files per month after {dict(sorted(per_month.items()))}; "
          f"specs after {sorted({f['spec_id'] for f in after})}; procedure result {result}")


def main() -> int:
    spark = config.spark_session("probe_two_spec_compaction")
    spark.conf.set(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
    spark.conf.set(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
    spark.conf.set(f"spark.sql.catalog.{CATALOG}.warehouse", WAREHOUSE)
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.db")
    stamp = int(time.time())
    tables = [f"{CATALOG}.db.t{i}_{stamp}" for i in (1, 2, 3, 4)]
    try:
        build(spark, tables[0], evolve=False)
        observe(spark, tables[0], "T1 one spec, compact()", maintain_tables.compact)
        build(spark, tables[1], evolve=True)
        observe(spark, tables[1], "T2 two specs, compact()", maintain_tables.compact)
        build(spark, tables[2], evolve=True)
        observe(spark, tables[2], "T3 two specs, one call per month", per_month_rewrite)
        build(spark, tables[3], evolve=True, new_files=2)
        observe(spark, tables[3], "T4 both specs hold files, compact()", maintain_tables.compact)
    finally:
        for t in tables:
            spark.sql(f"DROP TABLE IF EXISTS {t} PURGE")
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
