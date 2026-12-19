# suite: lake (reads a built lake; run on its own, PIPELINE.md "Tests")
"""The fingerprint reconcile of events gives the old exact check's answer, and catches a broken file (STEP 4).

Read only (the lake is read, never written). Usage (exit 0 = pass):

    spark-submit /home/jovyan/work/tests/check_reconcile_fingerprints.py --dataset dev

Checks, each printed OK or FAIL:
  1 same answer: reconcile_events.full_check() on the built tables gives 0 unbalanced files and 0
    missing / doubled / orphan rows, as the old full join (reconcile.id_check) does on the same tables.
  2 same month counts: its curated rows per (source, month) equal reconcile.counts(curated_ids).
  3 deep mode: full_check(deep=True) (the exact join on every file) also gives 0 everywhere.
  4 a dropped row is caught: with one curated row removed from the landed frame, exactly that row's
    file is unbalanced, and the exact join over that file reports missing = 1.
  5 a doubled row is caught: with one curated row added twice, exactly that file is unbalanced, and
    the exact join reports written_twice = 1.
Checks 4 and 5 change a frame in memory, never a table.
Edge case: the dropped row is the first row of the busiest file, so the file has other rows left.
"""

import argparse
import sys

import jobs_path  # noqa: E402,F401  (work/jobs and work/tests on sys.path)

from pyspark.sql import functions as F  # noqa: E402

import config  # noqa: E402
from common.logs import get_logger  # noqa: E402
from schema_gate import run_gate  # noqa: E402
from steps import file_fingerprints as fp  # noqa: E402
from steps import load_events, reconcile, reconcile_events, source_files  # noqa: E402

log = get_logger("check_reconcile_fingerprints")


def broken(spark, ns, registry, curated, rejected, change):
    """(unbalanced files, exact-join result over them) after `change` is applied to the curated frame."""
    landed = fp.by_file(fp.parts(change(curated)) + fp.parts(rejected))
    bad = fp.unbalanced(fp.expected({r.file_id: r.row_count for r in registry}), landed)
    known = {r.file_id: r for r in registry}
    platform = {s: p for p, s in load_events.SOURCES.items()}
    local = {p: [] for p in load_events.SOURCES}
    for f in bad:
        local[platform[known[f].source]].append(known[f].source_file.removeprefix("file:"))
    paths = source_files.paths(spark, ns)
    rows = (change(curated).unionByName(rejected).where(F.col("file_id").isin(bad))
            .join(F.broadcast(paths), "file_id").select("source_file", F.col("row_index").alias("source_row")))
    return bad, reconcile.scoped_id_check(load_events.read_raw_ids(spark, local), rows, rows)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", required=True, choices=sorted(config.NAMESPACES))
    args = ap.parse_args()
    ns = config.namespace(args.dataset)
    checked, _ = run_gate(config.dataset_dir(args.dataset))
    files = load_events.files_by_platform(checked)
    spark = config.spark_session("check_reconcile_fingerprints")
    failures = 0

    def report(name: str, ok: bool, detail: str) -> None:
        nonlocal failures
        failures += not ok
        log.info("check %s %s %s", name, detail, "OK" if ok else "FAIL")

    try:
        zero = {"missing": 0, "written_twice": 0, "no_raw_ancestor": 0}
        months, ids = reconcile_events.full_check(spark, ns, files)
        curated_ids = load_events.curated_ids(spark, ns)
        old = reconcile.id_check(spark, ns, load_events.read_raw_ids(spark, files), curated_ids,
                                 list(load_events.SOURCES.values()))
        report("1 same answer", ids == {**zero, "files_unbalanced": 0} and old == zero, f"new {ids} old {old}")
        old_months = reconcile.counts(curated_ids)
        report("2 same month counts", months == old_months, f"{len(months)} (source, month) keys, "
               f"{sum(months.values())} rows new, {sum(old_months.values())} old")
        _, deep = reconcile_events.full_check(spark, ns, files, deep=True)
        report("3 deep mode", deep == {**zero, "files_unbalanced": 0}, str(deep))

        registry = reconcile_events._registry(spark, ns, files)
        busiest = max(registry, key=lambda r: r.row_count).file_id
        curated, rejected = reconcile_events._landed(spark, ns)
        first = (F.col("file_id") == busiest) & (F.col("row_index") == 0)
        bad, got = broken(spark, ns, registry, curated, rejected, lambda df: df.where(~first))
        report("4 dropped row", bad == [busiest] and got == {**zero, "missing": 1}, f"file {busiest}: {bad} {got}")
        bad, got = broken(spark, ns, registry, curated, rejected, lambda df: df.unionByName(df.where(first)))
        report("5 doubled row", bad == [busiest] and got == {**zero, "written_twice": 1},
               f"file {busiest}: {bad} {got}")
    finally:
        spark.stop()
    log.info("%s: %d failure(s)", "PASS" if not failures else "FAIL", failures)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
