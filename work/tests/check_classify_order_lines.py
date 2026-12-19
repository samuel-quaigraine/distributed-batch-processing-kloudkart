# suite: no-lake (run by work/run/tests.sh)
"""Crafted-row test of steps.load_order_lines.classify and its stop rules. In memory only.

    spark-submit /home/jovyan/work/tests/check_classify_order_lines.py     (exit 0 = pass)

Kept/rejected cases (expected outcome, rule and order_ts written before running):
  o1  copies exported 2025-12-02 (pending) and 2026-01-05 (delivered) -> newer kept,
      older REEXPORT_DUPLICATE with "pending->delivered" in the detail             (3.1)
  o2  copy with NULL exported_at sorts first, valid copy -> INVALID_VALUE, valid kept (3.2)
  o3  web, export 60 s after the purchase event -> PURCHASE_EVENT, order_ts = event (3.5)
  o4  app, event 2025-06-01 10:00, export 61 min later -> ORDER_TS_APP_PLUS_1H, event time
  o5  app, no event, export 2025-06-01 10:00 -> ORDER_TS_FALLBACK_RANGE, 09:00       (3.7)
  o6  web, no event -> ORDER_TS_RAW_NO_EVENT, raw time
  o7  app, no event, export 2025-03-01 00:30 (raw - 1 h is before the range) -> RAW_NO_EVENT
  o8  web, event 2026-09-30 23:59:30, export 2026-10-01 00:00:10 -> kept: the corrected time
      is inside the history although the raw time is not                         (3.13)
  o9  web, event 2026-10-01 00:00:00 -> OUT_OF_HISTORY
  o10 web, event 2024-10-01 00:00:00 (first instant) -> kept
  o11 two purchase events 30 s apart -> order_ts = the earlier one                (3.4)
  o12 FREEGIFT line -> kept, no stop                                             (3.12)
  o13 NULL order_id -> INVALID_VALUE, detail names order_id, no stop     (review 2026-12-15)
  o14 two copies with NULL order_ts and the same exported_at, order has a purchase event
      -> both INVALID_VALUE, rule NULL, and neither the tie nor the gap rule stops the run
Stop cases (each alone added to the kept rows -> OrderLinesStopError):
  s1  two valid copies with the same exported_at                                  (3.1)
  s2  app, export 60 min after an event in 2026-06 (outside the shift range)      (3.6)
  s3  web, export 30 min after the event                                          (3.6)
  s4  promo code not in promotions                                                (3.12)
"""

import sys

import jobs_path  # noqa: E402,F401  (work/jobs and work/tests on sys.path)

from pyspark.sql import functions as F  # noqa: E402

import config  # noqa: E402
from steps.load_order_lines import (OrderLinesStopError, classify, purchase_times,  # noqa: E402
                                    require_decidable)

LINES_SCHEMA = ("order_id string, line_no int, channel string, status string, promo_code string, "
                "order_ts_raw string, exported_at string, source_file string, source_row bigint")
EVENTS_SCHEMA = "order_id string, event_type string, event_ts string"
PROMOS = ["FS2511A"]

LINES = [
    ("o1", 1, "web", "pending", None, "2025-11-10 10:00:00", "2025-12-02 02:15:00", "e1.parquet", 0),
    ("o1", 1, "web", "delivered", None, "2025-11-10 10:00:00", "2026-01-05 02:15:00", "e2.parquet", 0),
    ("o2", 1, "web", "delivered", None, "2025-11-10 11:00:00", None, "z9.parquet", 0),
    ("o2", 1, "web", "delivered", None, "2025-11-10 11:00:00", "2025-12-02 02:15:00", "e1.parquet", 1),
    ("o3", 1, "web", "delivered", None, "2025-06-01 10:01:00", "2025-07-02 02:15:00", "e3.parquet", 0),
    ("o4", 1, "app", "delivered", "FS2511A", "2025-06-01 11:01:00", "2025-07-02 02:15:00", "e3.parquet", 1),
    ("o5", 1, "app", "delivered", None, "2025-06-01 10:00:00", "2025-07-02 02:15:00", "e3.parquet", 2),
    ("o6", 1, "web", "delivered", None, "2025-06-01 10:00:00", "2025-07-02 02:15:00", "e3.parquet", 3),
    ("o7", 1, "app", "delivered", None, "2025-03-01 00:30:00", "2025-04-02 02:15:00", "e4.parquet", 0),
    ("o8", 1, "web", "delivered", None, "2026-10-01 00:00:10", "2026-10-02 02:15:00", "e5.parquet", 0),
    ("o9", 1, "web", "delivered", None, "2026-10-01 00:00:20", "2026-10-02 02:15:00", "e5.parquet", 1),
    ("o10", 1, "web", "delivered", None, "2024-10-01 00:00:40", "2024-11-02 02:15:00", "e6.parquet", 0),
    ("o11", 1, "web", "delivered", None, "2025-06-01 12:00:30", "2025-07-02 02:15:00", "e3.parquet", 4),
    ("o12", 2, "web", "delivered", "FREEGIFT", "2025-06-01 10:01:00", "2025-07-02 02:15:00", "e3.parquet", 5),
    (None, 1, "web", "delivered", None, "2025-06-01 10:00:00", "2025-07-02 02:15:00", "e9.parquet", 0),
    ("o14", 1, "app", "delivered", None, None, "2025-07-02 02:15:00", "e9.parquet", 1),
    ("o14", 1, "app", "delivered", None, None, "2025-07-02 02:15:00", "e10.parquet", 0),
]
EVENTS = [
    ("o1", "purchase", "2025-11-10 10:00:00"), ("o2", "purchase", "2025-11-10 11:00:00"),
    ("o3", "purchase", "2025-06-01 10:00:00"), ("o4", "purchase", "2025-06-01 10:00:00"),
    ("o8", "purchase", "2026-09-30 23:59:30"), ("o9", "purchase", "2026-10-01 00:00:00"),
    ("o10", "purchase", "2024-10-01 00:00:00"), ("o11", "purchase", "2025-06-01 12:00:30"),
    ("o11", "purchase", "2025-06-01 12:00:00"), ("o11", "page_view", "2025-06-01 11:00:00"),
    ("o12", "purchase", "2025-06-01 10:00:00"), ("o14", "purchase", "2025-06-01 10:00:00"),
    ("s2", "purchase", "2026-06-01 10:00:00"), ("s3", "purchase", "2025-06-01 10:00:00"),
]
EXPECTED = {  # (order_id, source_file): (outcome, order_ts_rule, order_ts)
    ("o1", "e2.parquet"): ("kept", "PURCHASE_EVENT", "2025-11-10 10:00:00"),
    ("o1", "e1.parquet"): ("REEXPORT_DUPLICATE", "PURCHASE_EVENT", "2025-11-10 10:00:00"),
    ("o2", "z9.parquet"): ("INVALID_VALUE", "PURCHASE_EVENT", "2025-11-10 11:00:00"),
    ("o2", "e1.parquet"): ("kept", "PURCHASE_EVENT", "2025-11-10 11:00:00"),
    ("o3", "e3.parquet"): ("kept", "PURCHASE_EVENT", "2025-06-01 10:00:00"),
    ("o4", "e3.parquet"): ("kept", "ORDER_TS_APP_PLUS_1H", "2025-06-01 10:00:00"),
    ("o5", "e3.parquet"): ("kept", "ORDER_TS_FALLBACK_RANGE", "2025-06-01 09:00:00"),
    ("o6", "e3.parquet"): ("kept", "ORDER_TS_RAW_NO_EVENT", "2025-06-01 10:00:00"),
    ("o7", "e4.parquet"): ("kept", "ORDER_TS_RAW_NO_EVENT", "2025-03-01 00:30:00"),
    ("o8", "e5.parquet"): ("kept", "PURCHASE_EVENT", "2026-09-30 23:59:30"),
    ("o9", "e5.parquet"): ("OUT_OF_HISTORY", "PURCHASE_EVENT", "2026-10-01 00:00:00"),
    ("o10", "e6.parquet"): ("kept", "PURCHASE_EVENT", "2024-10-01 00:00:00"),
    ("o11", "e3.parquet"): ("kept", "PURCHASE_EVENT", "2025-06-01 12:00:00"),
    ("o12", "e3.parquet"): ("kept", "PURCHASE_EVENT", "2025-06-01 10:00:00"),
    (None, "e9.parquet"): ("INVALID_VALUE", "ORDER_TS_RAW_NO_EVENT", "2025-06-01 10:00:00"),
    ("o14", "e9.parquet"): ("INVALID_VALUE", None, "None"),
    ("o14", "e10.parquet"): ("INVALID_VALUE", None, "None"),
}
DETAILS = {None: "NULL: order_id", "o14": "NULL: order_ts"}   # invalid rows name their NULL columns
STOP_CASES = {
    "s1": [("s1", 1, "web", "delivered", None, "2025-06-01 10:00:00", "2025-07-02 02:15:00", "e3.parquet", 9),
           ("s1", 1, "web", "delivered", None, "2025-06-01 10:00:00", "2025-07-02 02:15:00", "e7.parquet", 0)],
    "s2": [("s2", 1, "app", "delivered", None, "2026-06-01 11:00:00", "2026-07-02 02:15:00", "e8.parquet", 0)],
    "s3": [("s3", 1, "web", "delivered", None, "2025-06-01 10:30:00", "2025-07-02 02:15:00", "e3.parquet", 9)],
    "s4": [("s4", 1, "web", "delivered", "NOPE99", "2025-06-01 10:00:00", "2025-07-02 02:15:00", "e3.parquet", 9)],
}


def frames(spark, lines):
    df = (spark.createDataFrame(lines, LINES_SCHEMA)
          .withColumn("order_ts_raw", F.col("order_ts_raw").cast("timestamp"))
          .withColumn("exported_at", F.col("exported_at").cast("timestamp")))
    ev = spark.createDataFrame(EVENTS, EVENTS_SCHEMA).withColumn("event_ts", F.col("event_ts").cast("timestamp"))
    return classify(df, purchase_times(ev))


def main() -> int:
    spark = config.spark_session("check_classify_order_lines")
    failures = []
    try:
        cl = frames(spark, LINES)
        got = {(r.order_id, r.source_file): (r.o, r.order_ts_rule, str(r.order_ts))
               for r in cl.select("order_id", "source_file", "order_ts_rule", "order_ts",
                                  F.coalesce("_reason", F.lit("kept")).alias("o")).collect()}
        failures += [f"{k}: expected {v}, got {got.get(k)}" for k, v in EXPECTED.items() if got.get(k) != v]
        failures += [f"unexpected row {k}" for k in got if k not in EXPECTED]
        detail = cl.where("order_id = 'o1' and _reason is not null").first()._detail
        if "superseded by e2.parquet:0" not in detail or "pending->delivered" not in detail:
            failures.append(f"o1 detail: {detail}")
        for oid, text in DETAILS.items():
            cond = F.col("order_id").isNull() if oid is None else F.col("order_id") == oid
            got_detail = [r._detail for r in cl.where(cond).collect()]
            if not got_detail or any(d != text for d in got_detail):
                failures.append(f"{oid} detail: expected {text!r}, got {got_detail}")
        try:
            require_decidable(cl, PROMOS)
        except OrderLinesStopError as exc:
            failures.append(f"clean rows stopped: {exc}")
        for name, extra in STOP_CASES.items():
            try:
                require_decidable(frames(spark, LINES + extra), PROMOS)
                failures.append(f"{name}: did not stop")
            except OrderLinesStopError as exc:
                print(f"STOP {name}: {str(exc)[:110]}")
    finally:
        spark.stop()
    for f in failures:
        print("FAIL", f)
    print("PASS" if not failures else f"{len(failures)} FAILURES")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
