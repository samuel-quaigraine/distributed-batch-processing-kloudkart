# suite: no-lake (run by work/run/tests.sh)
"""Crafted-row test of the improvement: does a promotion's gain survive outside its window? In memory only.

    spark-submit /home/jovyan/work/tests/check_promo_net_effect.py     (exit 0 = pass)

Written before steps/promo_net_effect.py (2026-12-18), so its first run must fail on the missing
import (evidence/phase7_net_effect_tests_before.txt). The rule (PHASES.md decision 7.i1):
for the promotion and each used comparison window, a 5-day span around the window's day D:
the day before (D-1), the sale day (D), the 3 days after (D+1..D+3). Net revenue, discount and
gross sales of the promotion's category (any category for ALL), delivered and pending lines, by
order_ts day (ADR-001). A comparison span is dropped if any day is outside the history or holds
another promotion of the same category or ALL. Comparison value: median over the clean spans.

Rows (Fashion product 1, Groceries product 2; every line quantity 1 unless stated):
  PA Fashion, Wed 2025-03-12. Own span: 03-11 nothing; 03-12 10 x 100 with discount 200 delivered
     plus 100 pending (net 900, gross 1,100, discount 200), and a cancelled 500, a returned 300 and a
     Groceries 700 that must not count; 03-13 100; 03-16 5,000 (outside the span).
     Comparisons: wk1 D=03-05 before 100, day 200, after 300 (100 on each of 3 days);
                  wk2 D=02-26 10,000, dropped: PX (Fashion) runs 02-27, inside its span;
                  wk3 D=02-19 before 300, day 400, after 100;
                  wk4 D=02-12 before 200, day 300, after 200 (on 02-14);
                  wk5 D=02-05 10,000, dropped: PZ (ALL) runs 02-06.
     PG (Groceries) on 03-13 is inside PA's own span but another category: PA stays OK.
     -> comparison_spans 3; before 0 vs 200 (-200); sale day 900 vs 300 (+600); after 100 vs 200
        (-100); 5 days 1,000 vs median(600, 800, 700) = 700 (+300); window lift 600 -> kept 50.0%;
        discount 200 vs 0, gross 1,200 vs 700 -> break-even margin 200 / 500 = 40.0%.
  PB Fashion, 2026-09-29: span runs to 2026-10-02, past the history -> OUTSIDE_HISTORY, no lift.
  PC Groceries, 2024-10-08: its only comparison span starts 2024-09-30, before the history ->
     comparison_spans 0, NO_COMPARISON, own values kept, comparison and lift NULL.
  PX Fashion, Thu 2025-02-27: PY (Fashion) runs 2025-03-01, inside PX's span -> OTHER_PROMOTION_NEAR.
"""

import re
import sys
from datetime import date, datetime as dt
from decimal import Decimal as D
from pathlib import Path

import jobs_path  # noqa: E402,F401  (work/jobs and work/tests on sys.path)

import config  # noqa: E402
from steps.promo_net_effect import net_effect  # noqa: E402

failures: list[str] = []


def check(name: str, got, want) -> None:
    if got != want:
        failures.append(f"{name}: got {got!r}, want {want!r}")


spark = config.spark_session("check_promo_net_effect")
products = spark.createDataFrame([(1, "Fashion"), (2, "Groceries")], "product_id int, category string")
promotions = spark.createDataFrame(
    [("PA", "Fashion", dt(2025, 3, 12, 14), dt(2025, 3, 12, 16)),
     ("PB", "Fashion", dt(2026, 9, 29, 14), dt(2026, 9, 29, 16)),
     ("PC", "Groceries", dt(2024, 10, 8, 14), dt(2024, 10, 8, 16)),
     ("PX", "Fashion", dt(2025, 2, 27, 14), dt(2025, 2, 27, 16)),
     ("PY", "Fashion", dt(2025, 3, 1, 14), dt(2025, 3, 1, 16)),
     ("PZ", "ALL", dt(2025, 2, 6, 0), dt(2025, 2, 7, 0)),
     ("PG", "Groceries", dt(2025, 3, 13, 14), dt(2025, 3, 13, 16))],
    "promo_code string, category string, starts_at timestamp, ends_at timestamp")
windows = spark.createDataFrame(
    [("PA", 0, dt(2025, 3, 12, 14), True), ("PA", 1, dt(2025, 3, 5, 14), True),
       ("PA", 2, dt(2025, 2, 26, 14), True), ("PA", 3, dt(2025, 2, 19, 14), True),
       ("PA", 4, dt(2025, 2, 12, 14), True), ("PA", 5, dt(2025, 2, 5, 14), True),
       ("PA", 6, dt(2025, 1, 29, 14), False),                       # not used: must be ignored
       ("PB", 0, dt(2026, 9, 29, 14), True), ("PB", 1, dt(2026, 9, 22, 14), True),
       ("PC", 0, dt(2024, 10, 8, 14), True), ("PC", 1, dt(2024, 10, 1, 14), True),
       ("PX", 0, dt(2025, 2, 27, 14), True)],    "promo_code string, weeks_before int, window_start timestamp, used boolean")

n = 0


def line(day: date, amount: int, status: str = "delivered", product: int = 1, qty: int = 1,
         discount: int = 0) -> tuple:
    global n
    n += 1
    return (f"O{n}", 1, product, qty, D(amount), D(discount), None, dt(day.year, day.month, day.day, 12), status)


d = date
lines = spark.createDataFrame(
    [line(d(2025, 3, 12), 100, qty=10, discount=200), line(d(2025, 3, 12), 100, "pending"),
     line(d(2025, 3, 12), 500, "cancelled"), line(d(2025, 3, 12), 300, "returned"),
     line(d(2025, 3, 12), 700, product=2), line(d(2025, 3, 13), 100), line(d(2025, 3, 16), 5000),
     # wk1
     line(d(2025, 3, 4), 100), line(d(2025, 3, 5), 200),
     line(d(2025, 3, 6), 100), line(d(2025, 3, 7), 100), line(d(2025, 3, 8), 100),
     # wk2, dropped
     line(d(2025, 2, 26), 10000),
     # wk3
     line(d(2025, 2, 18), 300), line(d(2025, 2, 19), 400), line(d(2025, 2, 20), 100),
     # wk4
     line(d(2025, 2, 11), 200), line(d(2025, 2, 12), 300), line(d(2025, 2, 14), 200),
     # wk5, dropped
     line(d(2025, 2, 5), 10000),
     # PC own sale day
     line(d(2024, 10, 8), 250, product=2)],
    "order_id string, line_no int, product_id int, quantity int, unit_price_ghs decimal(12,2), "
    "discount_ghs decimal(12,2), promo_code string, order_ts timestamp, status string")
perf = spark.createDataFrame(
    [("PA", D("600.00")), ("PB", None), ("PC", None), ("PX", None)],
    "promo_code string, lift_net_revenue_ghs decimal(16,2)")

out = net_effect(windows, promotions, lines, products, perf, date(2024, 10, 1), date(2026, 10, 1))
rows = {r.promo_code: r.asDict() for r in out.collect()}
check("one row per promotion with windows", sorted(rows), ["PA", "PB", "PC", "PX"])

pa = rows.get("PA", {})
want_pa = {"category": "Fashion", "sale_day": d(2025, 3, 12), "span_status": "OK", "comparison_spans": 3,
           "net_day_before_ghs": D("0.00"), "base_net_day_before_ghs": D("200.00"), "lift_day_before_ghs": D("-200.00"),
           "net_sale_day_ghs": D("900.00"), "base_net_sale_day_ghs": D("300.00"), "lift_sale_day_ghs": D("600.00"),
           "net_3_days_after_ghs": D("100.00"), "base_net_3_days_after_ghs": D("200.00"),
           "lift_3_days_after_ghs": D("-100.00"),
           "net_5_days_ghs": D("1000.00"), "base_net_5_days_ghs": D("700.00"), "lift_5_days_ghs": D("300.00"),
           "window_lift_ghs": D("600.00"), "kept_pct": D("50.0"),
           "discount_5_days_ghs": D("200.00"), "base_discount_5_days_ghs": D("0.00"),
           "gross_5_days_ghs": D("1200.00"), "base_gross_5_days_ghs": D("700.00"),
           "break_even_margin_pct": D("40.0")}
for k, v in want_pa.items():
    check(f"PA {k}", pa.get(k), v)

check("PB status", rows.get("PB", {}).get("span_status"), "OUTSIDE_HISTORY")
check("PB lift_5_days", rows.get("PB", {}).get("lift_5_days_ghs", "missing"), None)
pc = rows.get("PC", {})
check("PC status / spans", (pc.get("span_status"), pc.get("comparison_spans")), ("NO_COMPARISON", 0))
check("PC own sale day kept", pc.get("net_sale_day_ghs"), D("250.00"))
check("PC comparison and lift NULL", (pc.get("base_net_5_days_ghs", "missing"), pc.get("lift_5_days_ghs", "missing"),
                                      pc.get("break_even_margin_pct", "missing")), (None, None, None))
check("PX status", rows.get("PX", {}).get("span_status"), "OTHER_PROMOTION_NEAR")
check("PX lift NULL", rows.get("PX", {}).get("lift_5_days_ghs", "missing"), None)

# The DDL must declare exactly the columns the job writes.
LINEAGE = ["order_lines_snapshot_id", "promo_windows_snapshot_id", "loaded_run_id"]
ddl = Path("/home/jovyan/work/jobs/ddl/promo_net_effect.sql")
ddl_cols = re.findall(r"^  (\w+)\s+[A-Z]", ddl.read_text(), flags=re.M) if ddl.exists() else []
check("promo_net_effect DDL columns", sorted(ddl_cols), sorted(out.columns + LINEAGE))

spark.stop()
if failures:
    print("FAIL")
    for f in failures:
        print("  ", f)
    sys.exit(1)
print("PASS: net effect on 4 crafted promotions (clean, outside the history, no comparison, another "
      "promotion near); statuses, spans dropped by category and ALL, medians, kept share, break-even "
      "margin; DDL columns match")
