"""Redesign probes P2 and P3 (read only). Exit 0 = both pass.

    spark-submit /home/jovyan/work/probes/probe_row_identity.py --dataset history

P2 row identity: on 3 raw event files (the largest old-platform file, the largest and the smallest
new-platform file), read twice, _metadata.row_index must exist, start at 0, be contiguous (distinct
count = rows = max + 1, equal to the gate's footer count) and give the same (row_index, row hash)
pairs on both reads.
P3 tie-break safety: file_id = row_number() over (order by source_file) on the gate's event-file list,
computed by Spark so the order is Spark's string order. On the duplicate candidates only (valid rows
whose xxhash64(event_id) is seen more than once), the old keep rule (order by source_file, source_row)
and the new one (order by file_id, row_index) must keep exactly the same raw rows: 0 differences.
"""

import argparse
import sys
from pathlib import Path
from functools import reduce

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
import jobs_path  # noqa: E402,F401  (work/jobs and work/tests on sys.path)

from pyspark.sql import DataFrame, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

import config  # noqa: E402
from schema_gate import run_gate  # noqa: E402
from steps import load_events  # noqa: E402


def p2(spark, checked) -> list[str]:
    old = [c for c in checked if c.source == "events_old"]
    new = sorted((c for c in checked if c.source == "events_new"), key=lambda c: c.rows)
    picks = [("old", max(old, key=lambda c: c.rows)), ("new", new[-1]), ("new", new[0])]
    fails = []
    for platform, c in picks:
        def read() -> DataFrame:
            raw = spark.read.schema(load_events.RAW_SCHEMAS[platform]).parquet(c.path)
            return raw.select(F.col("_metadata.row_index").alias("ri"), F.xxhash64(*raw.columns).alias("h"))
        a, b = read(), read()
        s = a.agg(F.count(F.lit(1)).alias("n"), F.countDistinct("ri").alias("d"),
                  F.min("ri").alias("lo"), F.max("ri").alias("hi")).first()
        differ = a.exceptAll(b).count() + b.exceptAll(a).count()
        ok = s.lo == 0 and s.n == s.d == s.hi + 1 == c.rows and differ == 0
        print(f"P2 {'PASS' if ok else 'FAIL'} {platform} {c.path.split('/data/', 1)[-1]}: rows {s.n} (gate {c.rows}), "
              f"distinct row_index {s.d}, min {s.lo}, max {s.hi}, rows differing between reads {differ}")
        if not ok:
            fails.append(c.path)
    return fails


def p3(spark, checked) -> int:
    files = spark.createDataFrame([("file:" + c.path,) for c in checked if c.source.startswith("events_")],
                                  "source_file string")
    ids = files.withColumn("file_id", F.row_number().over(Window.orderBy("source_file")))
    by = load_events.files_by_platform(checked)
    events = reduce(DataFrame.unionByName, [load_events.read_platform(spark, by[p], p)
                                                        for p in load_events.present(by)])
    valid = events.where(F.col("event_id").isNotNull() & F.col("event_ts").isNotNull())
    h = valid.select(F.xxhash64("event_id").alias("_h"))
    repeated = h.groupBy("_h").count().where("count > 1").select("_h")
    pre = valid.withColumn("_h", F.xxhash64("event_id")).join(F.broadcast(repeated), "_h", "left_semi")
    cand = pre.join(F.broadcast(ids), "source_file").select("event_id", "source_file", "source_row", "file_id")
    unmatched = pre.count() - cand.count()          # a path missing from the file list would drop rows silently
    old_w = Window.partitionBy("event_id").orderBy("source_file", "source_row")
    new_w = Window.partitionBy("event_id").orderBy("file_id", "source_row")
    ranked = cand.withColumn("o", F.row_number().over(old_w)).withColumn("n", F.row_number().over(new_w))
    s = ranked.agg(F.count(F.lit(1)).alias("rows"), F.countDistinct("event_id").alias("ids"),
                   F.sum(F.when(F.col("o") == 1, 1).otherwise(0)).alias("kept"),
                   F.sum(F.when((F.col("o") == 1) != (F.col("n") == 1), 1).otherwise(0)).alias("diff")).first()
    n_files = ids.count()
    print(f"P3 {'PASS' if s['diff'] == 0 and unmatched == 0 else 'FAIL'}: {n_files} event files numbered; candidates {s['rows']:,} rows "
          f"of {s['ids']:,} event_ids; kept {s['kept']:,}; rows kept by one rule and not the other {s['diff']}; candidate rows without a file_id {unmatched}")
    return s["diff"] + unmatched


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", required=True, choices=sorted(config.NAMESPACES))
    ds = ap.parse_args().dataset
    spark = config.spark_session(f"probe_row_identity_{ds}")
    checked, _ = run_gate(config.dataset_dir(ds))
    bad = p2(spark, checked)
    diff = p3(spark, checked)
    print("PASS" if not bad and diff == 0 else "FAIL")
    return 0 if not bad and diff == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
