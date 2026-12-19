# suite: lake (reads a built lake; run on its own, PIPELINE.md "Tests")
"""Proof for tuning fix 3: reading the gate's file list starts no Spark listing job.

Read only (nothing written to the lake). Usage (exit 0 = pass):

    spark-submit /home/jovyan/work/tests/check_read_lists_on_driver.py --dataset dev

Background (work/scratch/fix3/DESIGN.md): the build reads exactly the schema gate's file list. With
more paths than spark.sql.sources.parallelPartitionDiscovery.threshold (default 32, Spark 4.1.2
configuration docs), Spark lists them in a separate job with one task per path (9,199 new-platform
paths on the history). Fix 3 sets the threshold in config.spark_session so the driver lists them.

Checks, each printed OK or FAIL:
  1 no listing job: creating the raw events DataFrames (load_events.read_platform for each platform,
    no action) starts 0 Spark jobs (statusTracker job ids before and after). Before the fix: 1 job.
  2 headroom: the session's threshold is above the dataset's event path count, so growth that
    outruns the setting fails here instead of silently bringing the listing job back.
  3 same rows: the rows read under the session's threshold and under the default (32) have the same
    count and the same sum of xxhash64(source_file, source_row): the setting changes how files are
    listed, not which rows are read. rows > 0.
"""

import argparse
import sys
from functools import reduce

import jobs_path  # noqa: E402,F401  (work/jobs and work/tests on sys.path)

from pyspark.sql import DataFrame  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

import config  # noqa: E402
from common.logs import get_logger  # noqa: E402
from schema_gate import run_gate  # noqa: E402
from steps import load_events  # noqa: E402

log = get_logger("check_read_lists_on_driver")
THRESHOLD_KEY = "spark.sql.sources.parallelPartitionDiscovery.threshold"
SPARK_DEFAULT = "32"   # Spark 4.1.2 configuration docs


def read_events(spark, files: dict) -> DataFrame:
    return reduce(DataFrame.unionByName,
                  [load_events.read_platform(spark, files[p], p) for p in load_events.present(files)])


def fingerprint(df: DataFrame) -> tuple:
    row = df.agg(F.count("*").alias("n"),
                 F.sum(F.xxhash64("source_file", "source_row").cast("decimal(38,0)")).alias("h")).first()
    return row.n, str(row.h)


def wait_for_listeners(spark) -> None:
    """Job ids reach statusTracker through the asynchronous listener bus: drain it first, so a job
    that ended just before the read returned is still seen (code review 2026-12-16)."""
    spark.sparkContext._jsc.sc().listenerBus().waitUntilEmpty()


def no_listing_job(spark, files: dict) -> list[str]:
    tracker = spark.sparkContext.statusTracker()
    before = set(tracker.getJobIdsForGroup(None))
    read_events(spark, files)
    wait_for_listeners(spark)
    started = sorted(set(tracker.getJobIdsForGroup(None)) - before)
    log.info("check 1 jobs started while creating the read: %s %s", started, "OK" if not started else "FAIL")
    return [] if not started else [f"check 1: {len(started)} job(s) started by the read"]


def headroom(spark, files: dict) -> list[str]:
    paths = sum(len(v) for v in files.values())
    threshold = int(spark.conf.get(THRESHOLD_KEY))
    ok = threshold > paths
    log.info("check 2 threshold %d, event paths %d %s", threshold, paths, "OK" if ok else "FAIL")
    return [] if ok else [f"check 2: threshold {threshold} <= {paths} paths"]


def same_rows(spark, files: dict) -> list[str]:
    session_value = spark.conf.get(THRESHOLD_KEY)
    now = fingerprint(read_events(spark, files))
    spark.conf.set(THRESHOLD_KEY, SPARK_DEFAULT)
    try:
        default = fingerprint(read_events(spark, files))
    finally:
        spark.conf.set(THRESHOLD_KEY, session_value)
    ok = now == default and now[0] > 0
    log.info("check 3 rows/hash session %s, default %s %s", now, default, "OK" if ok else "FAIL")
    return [] if ok else ["check 3: rows differ"]


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset", default="dev", choices=["dev", "history"])
    args = parser.parse_args()
    checked, _ = run_gate(config.dataset_dir(args.dataset))
    files = load_events.files_by_platform(checked)
    spark = config.spark_session("check_read_lists_on_driver")
    try:
        failures = no_listing_job(spark, files) + headroom(spark, files) + same_rows(spark, files)
    finally:
        spark.stop()
    for f in failures:
        log.error("FAIL %s", f)
    log.info("%s: %d failure(s)", "PASS" if not failures else "FAIL", len(failures))
    return 0 if not failures else 1


if __name__ == "__main__":
    sys.exit(main())
