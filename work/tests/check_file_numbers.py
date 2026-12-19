# suite: no-lake (run by work/run/tests.sh)
"""Crafted-row test of the reconciliation's raw file numbering (tuning fix 3b). In memory only.

    spark-submit /home/jovyan/work/tests/check_file_numbers.py     (exit 0 = pass)

Cases (expected outcome written before running), through reconcile.scoped_id_check:
  c1  every raw row landed once -> missing 0, written_twice 0, no_raw_ancestor 0
  c2  raw a.parquet:1 never landed -> missing 1
  c3  raw b.parquet:0 landed twice -> written_twice 1
  c4  a required row with no raw ancestor (z.parquet:0) -> no_raw_ancestor 1
  c5  the physical plan has no Window (the old numbering ran row_number() over an unpartitioned
      window in one task). Before fix 3b: FAIL.
  c6  two file names given the same number -> FileNumberCollisionError (a shared number could hide
      a missing row behind a landed row of the other file). Before fix 3b: no such check.
"""

import sys

import jobs_path  # noqa: E402,F401  (work/jobs and work/tests on sys.path)

from pyspark.sql import functions as F  # noqa: E402

import config  # noqa: E402
from steps import reconcile  # noqa: E402

RAW = [("a.parquet", 0), ("a.parquet", 1), ("b.parquet", 0), ("b.parquet", 1)]
SCHEMA = "source_file string, source_row bigint"


def ids(spark, rows):
    return spark.createDataFrame(rows, SCHEMA)


def counts_cases(spark) -> list[str]:
    raw = ids(spark, RAW)
    cases = {
        "c1": (RAW, RAW, {"missing": 0, "written_twice": 0, "no_raw_ancestor": 0}),
        "c2": ([r for r in RAW if r != ("a.parquet", 1)], RAW[:1], {"missing": 1, "written_twice": 0, "no_raw_ancestor": 0}),
        "c3": (RAW + [("b.parquet", 0)], RAW[:1], {"missing": 0, "written_twice": 1, "no_raw_ancestor": 0}),
        "c4": (RAW, RAW[:1] + [("z.parquet", 0)], {"missing": 0, "written_twice": 0, "no_raw_ancestor": 1}),
    }
    failures = []
    for name, (landed, required, want) in cases.items():
        got = reconcile.scoped_id_check(raw, ids(spark, landed), ids(spark, required))
        print(f"{name} {got} {'OK' if got == want else 'FAIL'}")
        if got != want:
            failures.append(f"{name}: expected {want}, got {got}")
    return failures


def no_window(spark) -> list[str]:
    raw = ids(spark, RAW)
    spark.sparkContext.setJobDescription("c5")
    files = reconcile._file_numbers(raw) if hasattr(reconcile, "_file_numbers") else None
    plan = ("" if files is None else files._jdf.queryExecution().executedPlan().toString())
    if files is None:   # code before fix 3b: inspect the numbering it used inline
        from pyspark.sql import Window
        plan = (raw.select("source_file").distinct()
                .withColumn("file_no", F.row_number().over(Window.orderBy("source_file")))
                ._jdf.queryExecution().executedPlan().toString())
    if files is not None:
        files.unpersist()
    ok = "Window" not in plan
    print(f"c5 plan has Window: {not ok} {'OK' if ok else 'FAIL'}")
    return [] if ok else ["c5: the file numbering still uses a Window"]


def collision(spark) -> list[str]:
    error = getattr(reconcile, "FileNumberCollisionError", None)
    if error is None:
        print("c6 FAIL: no collision check")
        return ["c6: no collision check"]
    try:
        reconcile._file_numbers(ids(spark, RAW), number=lambda c: F.length(c).cast("bigint"))
    except error as err:
        print(f"c6 OK: {err}")
        return []
    print("c6 FAIL: colliding numbers were accepted")
    return ["c6: colliding numbers were accepted"]


def main() -> int:
    spark = config.spark_session("check_file_numbers")
    try:
        failures = counts_cases(spark) + no_window(spark) + collision(spark)
    finally:
        spark.stop()
    print(("PASS" if not failures else "FAIL") + f" check_file_numbers: {len(failures)} failure(s)")
    for f in failures:
        print("FAIL", f)
    return 0 if not failures else 1


if __name__ == "__main__":
    sys.exit(main())
