"""Layout experiment, step 1: build copies of the curated events table that differ in one layout choice.

WRITES TO THE LAKE (namespace <ns>_layout, never the curated namespace): the student runs it.

    spark-submit /home/jovyan/work/jobs/layout_variants.py --dataset dev|history

Why (context/grading_rubric.md criterion 4; context/lab_brief.md line 83): ADR-004 chose months(event_ts),
zstd and one file per month by reasoning. Each copy below changes exactly one of those choices, so
layout_queries.py can measure its effect on file count, bytes read and runtime for Adwoa's queries.

  base    the curated table itself (read only, not copied): months(event_ts), zstd, ~1 file per month
  day     days(event_ts) instead of months: the "partition by day" alternative (ADR-004 A)
  snappy  write.parquet.compression-codec = snappy instead of zstd (ADR-004 D)
  small   write.target-file-size-bytes = base median file size / SMALL_FILE_FACTOR: about
          SMALL_FILE_FACTOR files per month, the state of an uncompacted table

Every copy is a CREATE TABLE AS SELECT of the base table at one snapshot (recorded), so all copies
hold the same rows; the script stops (exit 1) if a copy's row count or content hash differs.
Rerun-safe: each copy is dropped (PURGE) and recreated. Experiment tables, not curated: each carries a
table COMMENT saying so; they are removed after the project (no deletion before all phases are done).
"""

import argparse
import json
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import config
from common.logs import get_logger, step

log = get_logger("layout_variants")
SMALL_FILE_FACTOR = 12          # small files: about 12 per month instead of 1 (a named choice)
REPORT_DIR = Path(__file__).resolve().parents[1] / "reports"


def variants(base_median_bytes: int) -> dict[str, tuple[str, dict[str, str]]]:
    """name -> (partition clause, table properties); each differs from base in one thing."""
    zstd = {"write.parquet.compression-codec": "zstd"}
    return {
        "day": ("days(event_ts)", zstd),
        "snappy": ("months(event_ts)", {"write.parquet.compression-codec": "snappy"}),
        "small": ("months(event_ts)", {**zstd, "write.target-file-size-bytes":
                                       str(max(base_median_bytes // SMALL_FILE_FACTOR, 1 << 20))}),
    }


def layout_ns(dataset: str) -> str:
    return f"{config.namespace(dataset)}_layout"


def fingerprint(spark: SparkSession, table: str, snapshot: int | None = None) -> tuple[int, str]:
    df = spark.read.option("snapshot-id", snapshot).table(table) if snapshot else spark.table(table)
    row = df.agg(F.count("*").alias("n"),
                 F.sum(F.xxhash64("event_id", "event_ts", "source_file", "source_row")
                       .cast("decimal(38,0)")).alias("h")).first()
    return row.n, str(row.h)


def file_stats(spark: SparkSession, table: str) -> dict:
    row = spark.sql(f"SELECT count(*) AS files, sum(file_size_in_bytes) AS bytes, "
                    f"percentile_approx(file_size_in_bytes, 0.5) AS median FROM {table}.files").first()
    return {"files": row.files, "bytes": row.bytes, "median_bytes": row.median}


def build(spark: SparkSession, base: str, snapshot: int, target: str, part: str, props: dict) -> None:
    tblprops = ", ".join([f"'{k}' = '{v}'" for k, v in {"format-version": "2", **props}.items()])
    spark.sql(f"DROP TABLE IF EXISTS {target} PURGE")
    spark.sql(f"CREATE TABLE {target} USING iceberg PARTITIONED BY ({part}) "
              f"COMMENT 'Layout experiment copy of {base} at snapshot {snapshot} (Phase 4, layout_variants.py). "
              f"Not a curated table: same rows and column meanings as {base}; differs only in layout.' "
              f"TBLPROPERTIES ({tblprops}) "
              f"AS SELECT * FROM {base} VERSION AS OF {snapshot}")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--dataset", required=True, choices=["dev", "history"])
    args = ap.parse_args()
    spark = config.spark_session(f"layout_variants_{args.dataset}")
    base, ns = f"{config.namespace(args.dataset)}.events", layout_ns(args.dataset)
    report = {"dataset": args.dataset, "base": base, "cpus": 4, "mem_gb": 6, "tables": {}}
    try:
        snapshot = spark.sql(f"SELECT snapshot_id FROM {base}.refs WHERE name = 'main'").first().snapshot_id
        expected = fingerprint(spark, base, snapshot)
        report["snapshot"], report["rows_hash"] = snapshot, list(expected)
        report["tables"]["base"] = {"table": base, **file_stats(spark, base)}
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {ns}")
        for name, (part, props) in variants(report["tables"]["base"]["median_bytes"]).items():
            target = f"{ns}.events_{name}"
            with step(log, f"build {name}"):
                build(spark, base, snapshot, target, part, props)
            got = fingerprint(spark, target)
            report["tables"][name] = {"table": target, "partition": part, "properties": props,
                                      **file_stats(spark, target), "same_rows": got == expected}
            log.info("%s %s rows/hash %s vs base %s", name, report["tables"][name], got, expected)
    finally:
        spark.stop()
    out = REPORT_DIR / f"layout_variants_{args.dataset}.json"
    out.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    bad = [n for n, t in report["tables"].items() if t.get("same_rows") is False]
    log.info("%s: report %s; copies with different rows: %s", "FAIL" if bad else "PASS", out, bad or "none")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
