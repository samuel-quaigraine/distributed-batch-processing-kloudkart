# suite: no-lake (run by work/run/tests.sh)
"""Crafted-row test of steps.load_events.classify and the unknown-name guard. In memory only.

    spark-submit /home/jovyan/work/tests/check_classify_events.py     (exit 0 = pass)

Cases (expected outcome written before running):
  x1  copy A has NULL event_ts and sorts first; copy B is valid -> A INVALID_VALUE, B kept
      (before the 2026-12-15 fix, B was wrongly DUPLICATE_EVENT of the rejected A)
  x2  two identical valid copies -> first by (source_file, source_row) kept, other DUPLICATE_EVENT
  x3  event_ts 2026-10-01 00:00:00 (first instant after the history) -> OUT_OF_HISTORY
  x4  event_ts 2024-10-01 00:00:00 (first instant of the history) -> kept
  x5  unknown name on the old platform -> UnknownEventTypeError
Added for tuning fix 2a (PHASES.md 4.d4; classify ranks only ids whose hash is seen twice):
  x6  three valid copies of one id in three files -> f0.parquet:9 (lowest file, row) kept; the two
      others DUPLICATE_EVENT with detail "repeat of the copy kept at f0.parquet:9"
  x7  p1 and q2, one copy each -> both kept, also when their hashes collide
  x8  copies of a repeated id: a.parquet has NULL event_ts (INVALID_VALUE); b.parquet:1 kept;
      c.parquet:2 DUPLICATE_EVENT of b.parquet:1 (an invalid copy is never the kept one)
Added for redesign STEP 3 (one-shuffle dedupe, steps/dedupe_events.kept_rows):
  x9  two copies outside the history (2026-10-01 01:00) -> a.parquet:40 OUT_OF_HISTORY, d.parquet:0
      DUPLICATE_EVENT of a.parquet:40 (duplicate wins over out-of-history for the later copy)
  kept_rows, with file_ids in path order, keeps exactly the rows classify keeps (same copy of x2, x6,
  x8); with file_ids in reverse path order it keeps a different copy (why require_path_order exists).
  x5 now stops through stored_repeated (raise_error inside the id-hash pass), not a separate scan.
Every case runs under three id hashes: the default (xxhash64), length(event_id) (every
two-letter id collides: x1-x8, p1, q2) and a constant (every id collides, so every row is ranked,
as before the fix). The outcome and the duplicate detail must be the same under all three.
Before fix 2a, classify takes no id_hash argument, so this test fails with a TypeError.
"""

import sys

import jobs_path  # noqa: E402,F401  (work/jobs and work/tests on sys.path)

from pyspark.sql import functions as F  # noqa: E402

import config  # noqa: E402
from steps.load_events import UnknownEventTypeError, classify, stored_repeated  # noqa: E402
from steps import dedupe_events, row_identity  # noqa: E402

ROWS = [  # event_id, event_ts, event_type (curated), platform, source_file, source_row
    ("x1", None, "page_view", "new", "a.parquet", 0),
    ("x1", "2026-02-10 10:00:00", "page_view", "new", "b.parquet", 0),
    ("x2", "2026-02-10 11:00:00", "cart_add", "new", "a.parquet", 5),
    ("x2", "2026-02-10 11:00:00", "cart_add", "new", "c.parquet", 1),
    ("x3", "2026-10-01 00:00:00", "page_view", "new", "a.parquet", 7),
    ("x4", "2024-10-01 00:00:00", "page_view", "old", "o.parquet", 0),
    ("x6", "2026-02-11 09:00:00", "page_view", "new", "f1.parquet", 3),
    ("x6", "2026-02-11 09:00:00", "page_view", "new", "f2.parquet", 0),
    ("x6", "2026-02-11 09:00:00", "page_view", "new", "f0.parquet", 9),
    ("p1", "2026-02-11 10:00:00", "page_view", "new", "a.parquet", 20),
    ("q2", "2026-02-11 10:00:00", "page_view", "new", "a.parquet", 21),
    ("x8", None, "cart_add", "new", "a.parquet", 30),
    ("x8", "2026-02-12 08:00:00", "cart_add", "new", "b.parquet", 1),
    ("x8", "2026-02-12 08:00:00", "cart_add", "new", "c.parquet", 2),
    ("x9", "2026-10-01 01:00:00", "page_view", "new", "d.parquet", 0),
    ("x9", "2026-10-01 01:00:00", "page_view", "new", "a.parquet", 40),
]
EXPECTED = {("x1", "a.parquet"): "INVALID_VALUE", ("x1", "b.parquet"): "kept",
            ("x2", "a.parquet"): "kept", ("x2", "c.parquet"): "DUPLICATE_EVENT",
            ("x3", "a.parquet"): "OUT_OF_HISTORY", ("x4", "o.parquet"): "kept",
            ("x6", "f0.parquet"): "kept", ("x6", "f1.parquet"): "DUPLICATE_EVENT",
            ("x6", "f2.parquet"): "DUPLICATE_EVENT", ("p1", "a.parquet"): "kept", ("q2", "a.parquet"): "kept",
            ("x8", "a.parquet"): "INVALID_VALUE", ("x8", "b.parquet"): "kept",
            ("x8", "c.parquet"): "DUPLICATE_EVENT",
            ("x9", "a.parquet"): "OUT_OF_HISTORY", ("x9", "d.parquet"): "DUPLICATE_EVENT"}
DUPLICATE_DETAIL = {("x2", "c.parquet"): "repeat of the copy kept at a.parquet:5",
                    ("x6", "f1.parquet"): "repeat of the copy kept at f0.parquet:9",
                    ("x6", "f2.parquet"): "repeat of the copy kept at f0.parquet:9",
                    ("x8", "c.parquet"): "repeat of the copy kept at b.parquet:1",
                    ("x9", "d.parquet"): "repeat of the copy kept at a.parquet:40"}


def id_hashes() -> dict:
    """Built after the session starts (a Column needs one)."""
    return {"default": None, "length (two-letter ids collide)": F.length("event_id").cast("bigint"),
            "constant (all collide)": F.lit(0).cast("bigint")}
SCHEMA = ("event_id string, event_ts string, event_type string, platform string, "
          "source_file string, source_row bigint")


def kept_rows_match(spark, df, names: list[str]) -> None:
    """kept_rows keeps classify's kept copies when file_ids follow path order, and not otherwise."""
    want = {k for k, v in EXPECTED.items() if v == "kept"}
    wide = df.select("*", *[F.lit(None).cast("string").alias(c) for c in dedupe_events.BUSINESS
                            if c not in df.columns])
    for label, ordered in (("path order", names), ("reverse", names[::-1])):
        paths = spark.createDataFrame(list(enumerate(ordered, 1)), "file_id int, source_file string")
        events = row_identity.identify(wide, paths.select("source_file", "file_id"))
        got = {(r.event_id, r.source_file) for r in
               dedupe_events.kept_rows(events).join(paths, "file_id").select("event_id", "source_file").collect()}
        if label == "path order":
            assert got == want, f"kept_rows, ids in path order: expected {sorted(want)}, got {sorted(got)}"
        else:
            assert got != want, "kept_rows with ids in reverse path order kept the same copies"


def main() -> int:
    spark = config.spark_session("check_classify_events")
    try:
        # the loader's frames carry the export's own name beside the curated one (the stop message names it)
        df = (spark.createDataFrame(ROWS, SCHEMA).withColumn("event_ts", F.to_timestamp("event_ts"))
              .withColumn("event_type_raw", F.col("event_type")))
        hashes = id_hashes()
        names = sorted({r[4] for r in ROWS})
        # file_ids in path order and in reverse: the keep rule must follow the path either way (STEP 1)
        numberings = {"ids in path order": names, "ids in reverse path order": names[::-1]}
        for numbering, ordered in numberings.items():
            paths = spark.createDataFrame(list(enumerate(ordered, 1)), "file_id int, source_file string")
            events = row_identity.identify(df, paths.select("source_file", "file_id"))
            for name, id_hash in hashes.items():
                rows = (classify(events, paths, id_hash=id_hash).join(paths, "file_id")
                        .select("event_id", "source_file", "_detail",
                                F.coalesce("_reason", F.lit("kept")).alias("outcome")).collect())
                got = {(r.event_id, r.source_file): r.outcome for r in rows}
                assert got == EXPECTED, f"classify, {numbering}, hash {name}: expected {EXPECTED}, got {got}"
                details = {(r.event_id, r.source_file): r._detail for r in rows if r.outcome == "DUPLICATE_EVENT"}
                assert details == DUPLICATE_DETAIL, (f"detail, {numbering}, hash {name}: "
                                                     f"expected {DUPLICATE_DETAIL}, got {details}")
        kept_rows_match(spark, df, names)
        unknown = df.withColumn("event_type", F.lit(None).cast("string")).withColumn(
            "event_type_raw", F.lit("add_cart"))
        try:
            stored_repeated(unknown)
        except UnknownEventTypeError as err:
            assert "add_cart" in str(err), err
        else:
            raise AssertionError("unknown event name did not stop the run")
        print(f"PASS check_classify_events: {len(ROWS)} rows as expected under {len(hashes)} id hashes "
              f"and {len(numberings)} file numberings; "
              "kept_rows keeps classify's copies only with ids in path order; unknown name stops the run")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
