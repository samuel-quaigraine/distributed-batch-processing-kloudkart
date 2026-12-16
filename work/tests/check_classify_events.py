"""Crafted-row test of steps.load_events.classify and the unknown-name guard. In memory only.

    spark-submit /home/jovyan/work/tests/check_classify_events.py     (exit 0 = pass)

Cases (expected outcome written before running):
  x1  copy A has NULL event_ts and sorts first; copy B is valid -> A INVALID_VALUE, B kept
      (before the 2026-12-15 fix, B was wrongly DUPLICATE_EVENT of the rejected A)
  x2  two identical valid copies -> first by (source_file, source_row) kept, other DUPLICATE_EVENT
  x3  event_ts 2026-10-01 00:00:00 (first instant after the history) -> OUT_OF_HISTORY
  x4  event_ts 2024-10-01 00:00:00 (first instant of the history) -> kept
  x5  unknown name on the old platform -> UnknownEventTypeError
"""

import sys

sys.path.insert(0, "/home/jovyan/work/jobs")

from pyspark.sql import functions as F  # noqa: E402

import config  # noqa: E402
from steps.load_events import UnknownEventTypeError, classify, require_known_event_types  # noqa: E402

ROWS = [  # event_id, event_ts, event_type (curated), platform, source_file, source_row
    ("x1", None, "page_view", "new", "a.parquet", 0),
    ("x1", "2026-02-10 10:00:00", "page_view", "new", "b.parquet", 0),
    ("x2", "2026-02-10 11:00:00", "cart_add", "new", "a.parquet", 5),
    ("x2", "2026-02-10 11:00:00", "cart_add", "new", "c.parquet", 1),
    ("x3", "2026-10-01 00:00:00", "page_view", "new", "a.parquet", 7),
    ("x4", "2024-10-01 00:00:00", "page_view", "old", "o.parquet", 0),
]
EXPECTED = {("x1", "a.parquet"): "INVALID_VALUE", ("x1", "b.parquet"): "kept",
            ("x2", "a.parquet"): "kept", ("x2", "c.parquet"): "DUPLICATE_EVENT",
            ("x3", "a.parquet"): "OUT_OF_HISTORY", ("x4", "o.parquet"): "kept"}
SCHEMA = ("event_id string, event_ts string, event_type string, platform string, "
          "source_file string, source_row bigint")


def main() -> int:
    spark = config.spark_session("check_classify_events")
    try:
        df = spark.createDataFrame(ROWS, SCHEMA).withColumn("event_ts", F.to_timestamp("event_ts"))
        got = {(r.event_id, r.source_file): r.outcome for r in classify(df).select(
            "event_id", "source_file", F.coalesce("_reason", F.lit("kept")).alias("outcome")).collect()}
        assert got == EXPECTED, f"classify: expected {EXPECTED}, got {got}"
        unknown = df.withColumn("event_type", F.lit(None).cast("string")).withColumn(
            "event_type_raw", F.lit("add_cart"))
        try:
            require_known_event_types(unknown)
        except UnknownEventTypeError as err:
            assert "add_cart" in str(err), err
        else:
            raise AssertionError("unknown event name did not stop the run")
        print("PASS check_classify_events: 6 rows classified as expected; unknown name stops the run")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
