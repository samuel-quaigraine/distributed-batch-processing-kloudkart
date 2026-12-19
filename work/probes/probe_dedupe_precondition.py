"""One-off precondition for the one-shuffle dedupe (redesign STEP 3). Read only; not part of the pipeline.

    spark-submit /home/jovyan/work/probes/probe_dedupe_precondition.py --dataset dev|history   (exit 0 = holds)

steps/dedupe_events.kept_rows groups valid raw events by every business column and keeps one row per
group. That equals one row per event_id only if copies of an event_id never differ in a business column:
    count(distinct event_id) == count(distinct business columns)        (valid rows: id and time not NULL)
If they differ, the ids whose copies differ are printed with their variants (up to 20) and the exit is 1:
the dedupe would keep two rows for such an id, so it must not be used until that is decided.
Profiling saw 0 such ids (data_findings.md F-05: copies identical); this probe's own run output confirms it:
evidence/step3_precondition_dev.txt and evidence/step3_precondition_history.txt (history: PASS, 107,493,893
distinct business rows = 107,493,893 distinct event_id). Raw files: the schema gate's list.
"""

import argparse
import sys
from pathlib import Path
from functools import reduce

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
import jobs_path  # noqa: E402,F401  (work/jobs and work/tests on sys.path)

from pyspark.sql import DataFrame  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

import config  # noqa: E402
from schema_gate import run_gate  # noqa: E402
from steps import dedupe_events, load_events  # noqa: E402

SHOWN = 20


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset", required=True, choices=["dev", "history"])
    args = parser.parse_args()
    checked, _ = run_gate(config.dataset_dir(args.dataset))
    files = load_events.files_by_platform(checked)
    spark = config.spark_session("probe_dedupe_precondition")
    try:
        raw = reduce(DataFrame.unionByName,
                     [load_events.read_platform(spark, files[p], p) for p in load_events.present(files)])
        valid = raw.where(F.col("event_id").isNotNull() & F.col("event_ts").isNotNull())
        variants = valid.select(*dedupe_events.BUSINESS).distinct()
        row = variants.agg(F.count(F.lit(1)).alias("rows"), F.countDistinct("event_id").alias("ids")).first()
        print(f"PRECONDITION {args.dataset}: distinct business rows {row.rows:,}, distinct event_id {row.ids:,}")
        if row.rows == row.ids:
            print("PASS copies of an event_id are identical in every business column")
            return 0
        bad = variants.groupBy("event_id").count().where(F.col("count") > 1).select("event_id").limit(SHOWN)
        for r in variants.join(bad, "event_id").orderBy("event_id").collect():
            print("DIFFERS", r.asDict())
        print("FAIL the one-shuffle dedupe would keep more than one row for the ids above")
        return 1
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
