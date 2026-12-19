# suite: lake (reads a built lake; run on its own, PIPELINE.md "Tests")
"""Proof for tuning fix 2a: ranking only hash candidates gives the same outcome for every raw event.

Read only (nothing written to the lake). Usage (exit 0 = pass):

    spark-submit /home/jovyan/work/tests/check_classify_equals_reference.py --dataset dev

Background (PHASES.md 4.d4, work/scratch/fix2/DESIGN.md): load_events.classify ranked every event
with a window over (event_id, _invalid), shuffling and sorting all rows and columns to find 0.4%
repeats. Fix 2a ranks only rows whose id hash is seen more than once; the rest keep copy 1.

Checks, each printed OK or FAIL:
  1 same outcome: classify(events) against the reference classify(events, id_hash=constant). A
    constant hash makes every valid row a candidate, so the reference ranks every row, which is the
    rule before the fix (check_classify_events.py proves the three hashes agree on crafted rows).
    Full outer join on the raw row id (file_id, row_index): 0 rows on one side only, 0 rows
    whose _reason, _detail or data_month differ (NULL-safe), and rows > 0.
  2 counts: kept, DUPLICATE_EVENT and OUT_OF_HISTORY per platform equal the reference's.
  3 plan: the physical plan of classify(events) has a BroadcastHashJoin (the candidate hashes), a
    Window and a Union (ranked candidates + the rest). The BroadcastHashJoin is what tells the two
    apart: before the fix the plan already has a Union (the two platforms' reads) and a Window. Check 3 runs first, so the run before the fix
    logs it as FAIL before classify(..., id_hash=...) stops the test with a TypeError.
  4 repeated ids computed once (redesign STEP 2): classify(events, paths, repeated=R), with R =
    repeated_hashes(events) stored by localCheckpoint as load_events does, has no HashAggregate keyed
    on the id hash _h in its physical plan (the count over every id is not run again), while the plan
    without R has at least one (control: the pattern does match) and the same outcome as the
    reference (check 1's comparison). The code before STEP 2 has no repeated_hashes, so the test
    stops there with an AttributeError (evidence/step2_test_before.txt).
  5 one-shuffle dedupe (redesign STEP 3): dedupe_events.kept_rows(events) holds exactly the rows the
    reference keeps (same file_id, row_index: 0 on one side only), and load_events.reject_rows holds
    exactly the reference's rejected rows with the same _reason and _detail. kept_rows's physical plan
    has one Exchange (hashpartitioning on _day), no Sort and no SortAggregate.
Edge cases: a NULL event_id or event_ts is never a candidate (INVALID_VALUE, copy 1), as before;
the raw files are the schema gate's list, as in a build. Dev only by default: on the history the
reference is the old full sort (~15 min), so the history is covered by the build's reconciliation.
"""

import argparse
import re
import sys

import jobs_path  # noqa: E402,F401  (work/jobs and work/tests on sys.path)

from functools import reduce  # noqa: E402

from pyspark.sql import DataFrame, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

import config  # noqa: E402
from common.logs import get_logger  # noqa: E402
from schema_gate import run_gate  # noqa: E402
from steps import load_events, row_identity  # noqa: E402

log = get_logger("check_classify_equals_reference")
COMPARED = ("_reason", "_detail", "data_month")


def raw_events(spark, dataset: str) -> DataFrame:
    checked, _ = run_gate(config.dataset_dir(dataset))
    files = load_events.files_by_platform(checked)
    raw = reduce(DataFrame.unionByName,
                 [load_events.read_platform(spark, files[p], p) for p in load_events.present(files)])
    return raw


def numbered(raw: DataFrame) -> tuple[DataFrame, DataFrame]:
    """(events with file_id/row_index, paths): file_ids in path order, as source_files assigns them first."""
    paths = (raw.select("source_file").distinct()
             .withColumn("file_id", F.row_number().over(Window.orderBy("source_file")).cast("int")))
    return row_identity.identify(raw, paths), paths.select("file_id", "source_file")


SHUFFLE = re.compile(r"\bExchange (hashpartitioning|rangepartitioning|SinglePartition|RoundRobinPartitioning)")
SORT = re.compile(r"\bSort \[|SortAggregate")   # check 5
HASH_AGG = re.compile(r"HashAggregate\(keys=\[[^]]*\], functions=\[count\(1\)\], output=\[_h#")   # check 4: final count by id hash


def same_outcome(new: DataFrame, ref: DataFrame) -> list[str]:
    key = ["file_id", "row_index"]
    a = new.select(*key, *[F.col(c).alias(f"n{c}") for c in COMPARED], F.lit(1).alias("in_new"))
    b = ref.select(*key, *[F.col(c).alias(f"r{c}") for c in COMPARED], F.lit(1).alias("in_ref"))
    differs = reduce(lambda x, y: x | y, [~F.col(f"n{c}").eqNullSafe(F.col(f"r{c}")) for c in COMPARED])
    row = a.join(b, key, "full_outer").agg(
        F.count("*").alias("rows"),
        F.sum(F.when(F.col("in_ref").isNull(), 1).otherwise(0)).alias("only_new"),
        F.sum(F.when(F.col("in_new").isNull(), 1).otherwise(0)).alias("only_ref"),
        F.sum(F.when(F.col("in_new").isNotNull() & F.col("in_ref").isNotNull() & differs, 1)
              .otherwise(0)).alias("differ")).first()
    log.info("check 1 rows %s, only in new %s, only in reference %s, differ %s",
             row.rows, row.only_new, row.only_ref, row.differ)
    ok = row.rows > 0 and row.only_new == 0 and row.only_ref == 0 and row.differ == 0
    log.info("check 1 same outcome %s", "OK" if ok else "FAIL")
    return [] if ok else [f"check 1: {row.asDict()}"]


def same_counts(new: DataFrame, ref: DataFrame) -> list[str]:
    def counts(df: DataFrame) -> dict:
        outcome = F.coalesce("_reason", F.lit("kept"))
        return {(r.platform, r.outcome): r["count"] for r in
                df.groupBy("platform", outcome.alias("outcome")).count().collect()}
    got, want = counts(new), counts(ref)
    log.info("check 2 counts new %s", dict(sorted(got.items())))
    log.info("check 2 counts %s", "OK" if got == want else f"FAIL reference {dict(sorted(want.items()))}")
    return [] if got == want else ["check 2: counts differ"]


def ranks_only_candidates(new: DataFrame) -> list[str]:
    plan = new._jdf.queryExecution().executedPlan().toString()
    has = {name: name in plan for name in ("BroadcastHashJoin", "Window", "Union")}
    ok = all(has.values())
    log.info("check 3 plan %s %s", has, "OK" if ok else "FAIL")
    return [] if ok else [f"check 3: plan lacks {[n for n, v in has.items() if not v]}"]


def aggregates_once(events: DataFrame, paths: DataFrame, ref: DataFrame) -> list[str]:
    def hash_aggregates(df: DataFrame) -> int:
        return len(HASH_AGG.findall(df._jdf.queryExecution().executedPlan().toString()))
    control = hash_aggregates(load_events.classify(events, paths))
    repeated = load_events.repeated_hashes(events).localCheckpoint(eager=True)
    new = load_events.classify(events, paths, repeated=repeated)
    stored = hash_aggregates(new)
    ok = control > 0 and stored == 0
    log.info("check 4 aggregates on _h: without a stored set %d (control, must be > 0), with it %d %s",
             control, stored, "OK" if ok else "FAIL")
    failures = [] if ok else [f"check 4: aggregates on _h control={control} stored={stored}"]
    return failures + [f.replace("check 1", "check 4") for f in same_outcome(new, ref)]


def one_shuffle(spark, dataset: str, paths: DataFrame, ref: DataFrame) -> list[str]:
    from steps import dedupe_events
    # Fresh, uncached input with the same file numbers: a cached input prints its own plan (the file
    # numbering's distinct and sort) inside this one and would be counted.
    local = spark.createDataFrame(paths.collect(), "file_id int, source_file string")
    events = row_identity.identify(raw_events(spark, dataset), local.select("source_file", "file_id"))
    repeated = load_events.repeated_hashes(events).localCheckpoint(eager=True)
    kept = dedupe_events.kept_rows(events)
    plan = kept._jdf.queryExecution().executedPlan().toString()
    exchanges, sorts = len(SHUFFLE.findall(plan)), len(SORT.findall(plan))
    key = ["file_id", "row_index"]
    want_kept = ref.where(F.col("_reason").isNull()).select(*key)
    got_kept = kept.select(*key)
    kept_diff = got_kept.exceptAll(want_kept).count() + want_kept.exceptAll(got_kept).count()
    cols = [*key, "_reason", "_detail"]
    want_rej = ref.where(F.col("_reason").isNotNull()).select(*cols)
    got_rej = load_events.reject_rows(events, local, repeated, None).select(*cols)
    rej_diff = got_rej.exceptAll(want_rej).count() + want_rej.exceptAll(got_rej).count()
    ok = exchanges == 1 and sorts == 0 and kept_diff == 0 and rej_diff == 0
    log.info("check 5 one shuffle: exchanges %d, sorts %d, kept rows differing %d, rejected rows differing %d %s",
             exchanges, sorts, kept_diff, rej_diff, "OK" if ok else "FAIL")
    return [] if ok else [f"check 5: exchanges={exchanges} sorts={sorts} kept_diff={kept_diff} rej_diff={rej_diff}"]


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset", default="dev", choices=["dev"])
    args = parser.parse_args()
    spark = config.spark_session("check_classify_equals_reference")
    try:
        events, paths = numbered(raw_events(spark, args.dataset))
        events, paths = events.cache(), paths.cache()
        new = load_events.classify(events, paths)
        failures = ranks_only_candidates(new)   # first: runs on the code before the fix too
        ref = load_events.classify(events, paths, id_hash=F.lit(0).cast("bigint"))
        failures += same_outcome(new, ref) + same_counts(new, ref) + aggregates_once(events, paths, ref)
        failures += one_shuffle(spark, args.dataset, paths, ref)
        events.unpersist()
    finally:
        spark.stop()
    for f in failures:
        log.error("FAIL %s", f)
    log.info("%s: %d failure(s)", "PASS" if not failures else "FAIL", len(failures))
    return 0 if not failures else 1


if __name__ == "__main__":
    sys.exit(main())
