"""Redesign probe P1: the cost of writing the events table on its own (WRITES lake.scratch only).

    spark-submit /home/jovyan/work/probes/probe_write_floor.py --dataset history [--keep]

Reads the already clean curated events ({ns}.events, every column) and writes every row into
lake.scratch.write_probe, created empty with the same schema, partition spec and write.* table
properties as {ns}.events, through the same call the build uses (common.lake.replace_all). Prints
the write's wall seconds (the action only, Spark already started), the snapshot summary (records,
files, bytes) and the Spark application id (for the event log). Then drops the probe table with
PURGE, unless --keep (for the layout branch). Never touches {ns}: lake.scratch is created for probes.
Decision rule (plan, risk controls): write <= 450 s proceed; > 450 s run the layout branch first.
Edge cases: an existing write_probe (a failed earlier probe) is dropped first; a failed write leaves
the probe table for inspection and exits 1.
"""

import argparse
import sys
from pathlib import Path
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
import jobs_path  # noqa: E402,F401  (work/jobs and work/tests on sys.path)

import config  # noqa: E402
from common.lake import replace_all  # noqa: E402

PROBE = "lake.scratch.write_probe"


def create_like(spark, source: str) -> None:
    props = {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {source}").collect()
             if r.key.startswith("write.") or r.key == "format-version"}
    part = [r.data_type for r in spark.sql(f"DESCRIBE TABLE EXTENDED {source}").collect()
            if r.col_name.startswith("Part ")]                     # e.g. ['days(event_ts)']
    if not part:
        raise RuntimeError(f"{source} reports no partition field; the probe would not match the build")
    cols = ", ".join(f"`{f.name}` {f.dataType.simpleString()}" for f in spark.table(source).schema.fields)
    tbl = ", ".join(f"'{k}' = '{v}'" for k, v in sorted(props.items()))
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.scratch")
    spark.sql(f"DROP TABLE IF EXISTS {PROBE} PURGE")
    spark.sql(f"CREATE TABLE {PROBE} ({cols}) USING iceberg PARTITIONED BY ({', '.join(part)}) "
              f"TBLPROPERTIES ({tbl})")
    print(f"P1 probe table: partitioned by {part}; properties {props}")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", required=True, choices=sorted(config.NAMESPACES))
    ap.add_argument("--keep", action="store_true", help="keep the probe table for the layout branch")
    args = ap.parse_args()
    spark = config.spark_session(f"probe_write_floor_{args.dataset}")
    source = f"{config.namespace(args.dataset)}.events"
    create_like(spark, source)
    print(f"P1 application id {spark.sparkContext.applicationId}")
    t0 = time.monotonic()
    replace_all(spark.table(source), PROBE)
    seconds = time.monotonic() - t0
    summary = spark.sql(f"SELECT summary FROM {PROBE}.snapshots ORDER BY committed_at DESC LIMIT 1").first()[0]
    keys = ("added-records", "added-data-files", "added-files-size")
    print(f"P1 write seconds {seconds:.1f}; " + ", ".join(f"{k} {summary.get(k)}" for k in keys))
    print(f"P1 {'PROCEED (<= 450 s)' if seconds <= 450 else 'LAYOUT BRANCH (> 450 s)'}")
    if not args.keep:
        spark.sql(f"DROP TABLE {PROBE} PURGE")
        print(f"P1 dropped {PROBE}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
