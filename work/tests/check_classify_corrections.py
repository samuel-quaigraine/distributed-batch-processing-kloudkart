# suite: no-lake (run by work/run/tests.sh)
"""Crafted-row test of steps.apply_corrections: typing, classification and stop rules. In memory only.

    spark-submit /home/jovyan/work/tests/check_classify_corrections.py     (exit 0 = pass)

Written before the module (2026-12-15), so its first run must fail on the missing import.
Extended 2026-12-16 after the step-4 code review (r11-r13, s3-s5; PHASES.md 4.11); those cases
were run against the unextended module first and failed.
Lines in order_lines (order_id, line_no, quantity, unit_price, discount):
  L1 1 (2 x 100.00, 0), L2 1 (1 x 50.00, 0), L3 1 (1 x 80.00, 0), L4 1 (1 x 30.00, 0),
  L5 1 (1 x 60.00, 5.00), L6 1 (1 x 70.00, 0), L7 1 (1 x 40.00, 0),
  L8 1 (1 x 50.00, NULL discount), L9 1 (NULL quantity x 20.00, 0)
Corrections (expected outcome; decision):
  r0  L1/1 40.00                -> applied                                  (4.4)
  r1  X9/1 10.00 (no such line) -> NO_MATCHING_LINE                         (4.5)
  r2  X9/1 10.00 again          -> NO_MATCHING_LINE, not REPEATED_CORRECTION
  r3  L2/1 15.00                -> applied (first copy by file row)
  r4  L2/1 15.00                -> REPEATED_CORRECTION, detail names row 3  (4.5)
  r5  L3/x 5.00                 -> INVALID_VALUE "line_no not an integer"   (4.3)
  r6  L3/1 abc                  -> INVALID_VALUE "correct_discount_ghs not a decimal"
  r7  L3/1 -1.00                -> INVALID_VALUE "correct_discount_ghs negative"
  r8  L4/1 31.00 (> 30.00 line) -> INVALID_VALUE "above the line value"     (4.5)
  r9  L3/1 20.00 raised_on bad  -> INVALID_VALUE "raised_on not a date"
  r10 L3/1 20.00                -> applied; the invalid r5-r7, r9 on the same line do not
                                   count as repeats or conflicts
  r11 L6/1 10.005               -> INVALID_VALUE "not a plain amount" (try_cast would round it)
  r12 L6/1 line_no "1.0"        -> INVALID_VALUE "line_no not an integer"
  r13 L7/1 0.00 (discount is 0) -> NO_CHANGE                                (4.11)
Stop cases (each added alone -> CorrectionsStopError):
  s1  L1/1 41.00 (r0 says 40.00, same line)    -> different values for one line   (4.5)
  s2  a correction for a line whose discount is already 5.00                      (4.5, A8)
  s3  a correction for a line whose discount is NULL (not provably 0)            (4.11)
  s4  a correction for a line whose quantity is NULL (line value unknown)        (4.11)
  s5  L7/1 10.00 beside r13's 0.00: a no-op and a change for one line conflict   (4.5, 4.11)
"""

import sys

import jobs_path  # noqa: E402,F401  (work/jobs and work/tests on sys.path)

from pyspark.sql import functions as F  # noqa: E402

import config  # noqa: E402
from steps.apply_corrections import (CorrectionsStopError, classify,  # noqa: E402
                                     require_decidable, type_corrections)

RAW_SCHEMA = ("order_id string, line_no string, correct_discount_ghs string, reason string, "
              "raised_on string, source_file string, source_row bigint")
LINES = [("L1", 1, 2, "100.00", "0.00"), ("L2", 1, 1, "50.00", "0.00"), ("L3", 1, 1, "80.00", "0.00"),
         ("L4", 1, 1, "30.00", "0.00"), ("L5", 1, 1, "60.00", "5.00"), ("L6", 1, 1, "70.00", "0.00"),
         ("L7", 1, 1, "40.00", "0.00"), ("L8", 1, 1, "50.00", None), ("L9", 1, None, "20.00", "0.00")]
R = "promo discount not recorded on app orders"
F_ = "f.csv"
RAW = [
    ("L1", "1", "40.00", R, "2026-09-18", F_, 0),
    ("X9", "1", "10.00", R, "2026-09-18", F_, 1),
    ("X9", "1", "10.00", R, "2026-09-18", F_, 2),
    ("L2", "1", "15.00", R, "2026-09-18", F_, 3),
    ("L2", "1", "15.00", R, "2026-09-18", F_, 4),
    ("L3", "x", "5.00", R, "2026-09-18", F_, 5),
    ("L3", "1", "abc", R, "2026-09-18", F_, 6),
    ("L3", "1", "-1.00", R, "2026-09-18", F_, 7),
    ("L4", "1", "31.00", R, "2026-09-18", F_, 8),
    ("L3", "1", "20.00", R, "18/09/2026", F_, 9),
    ("L3", "1", "20.00", R, "2026-09-18", F_, 10),
    ("L6", "1", "10.005", R, "2026-09-18", F_, 11),
    ("L6", "1.0", "10.00", R, "2026-09-18", F_, 12),
    ("L7", "1", "0.00", R, "2026-09-18", F_, 13),
]
EXPECTED = {0: ("applied", None), 1: ("NO_MATCHING_LINE", None), 2: ("NO_MATCHING_LINE", None),
            3: ("applied", None), 4: ("REPEATED_CORRECTION", "row 3"),
            5: ("INVALID_VALUE", "line_no not an integer"),
            6: ("INVALID_VALUE", "correct_discount_ghs not a decimal"),
            7: ("INVALID_VALUE", "correct_discount_ghs negative"),
            8: ("INVALID_VALUE", "above the line value"),
            9: ("INVALID_VALUE", "raised_on not a date"), 10: ("applied", None),
            11: ("INVALID_VALUE", "not a plain amount"), 12: ("INVALID_VALUE", "line_no not an integer"),
            13: ("NO_CHANGE", "nothing to change")}
STOP_CASES = {"s1": [("L1", "1", "41.00", R, "2026-09-18", F_, 14)],
              "s2": [("L5", "1", "12.00", R, "2026-09-18", F_, 14)],
              "s3": [("L8", "1", "12.00", R, "2026-09-18", F_, 14)],
              "s4": [("L9", "1", "5.00", R, "2026-09-18", F_, 14)],
              "s5": [("L7", "1", "10.00", R, "2026-09-18", F_, 14)]}


def classified(spark, raw_rows):
    lines = spark.createDataFrame(LINES, "order_id string, line_no int, quantity int, "
                                         "unit_price_ghs string, discount_ghs string").select(
        "order_id", "line_no", "quantity", F.col("unit_price_ghs").cast("decimal(12,2)").alias("unit_price_ghs"),
        F.col("discount_ghs").cast("decimal(12,2)").alias("discount_ghs"))
    return classify(type_corrections(spark.createDataFrame(raw_rows, RAW_SCHEMA)), lines)


def main() -> int:
    spark = config.spark_session("check_classify_corrections")
    failures = []
    try:
        cl = classified(spark, RAW)
        got = {r.source_row: (r.o, r._detail) for r in cl.select(
            "source_row", "_detail", F.coalesce("_reason", F.lit("applied")).alias("o")).collect()}
        for row, (outcome, text) in EXPECTED.items():
            g = got.get(row)
            if g is None or g[0] != outcome or (text and text not in (g[1] or "")):
                failures.append(f"row {row}: expected {outcome} / {text!r}, got {g}")
        failures += [f"unexpected row {k}" for k in got if k not in EXPECTED]
        try:
            require_decidable(cl)
        except CorrectionsStopError as exc:
            failures.append(f"clean rows stopped: {exc}")
        for name, extra in STOP_CASES.items():
            try:
                require_decidable(classified(spark, RAW + extra))
                failures.append(f"{name}: did not stop")
            except CorrectionsStopError as exc:
                print(f"STOP {name}: {str(exc)[:110]}")
    finally:
        spark.stop()
    for f in failures:
        print("FAIL", f)
    print("PASS" if not failures else f"{len(failures)} FAILURES")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
