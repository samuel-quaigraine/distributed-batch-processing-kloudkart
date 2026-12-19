# suite: no-lake (run by work/run/tests.sh)
"""Crafted-row test of the promotion lift (step 5): window choice, window measures, lift. In memory only.

    spark-submit /home/jovyan/work/tests/check_promo_performance.py     (exit 0 = pass)

Written before steps/promo_windows.py and steps/promo_performance.py (2026-12-16), so its first
run must fail on the missing import. Rules: ADR-001 (revenue), ADR-002 (comparison windows).
Extended after the step-5 review (2026-12-16): P7/P8 (LOW_TRAFFIC before OTHER_PROMOTION), Q1 (data
starting after the history start), X3 (whole day not a Friday), PC (empty comparison window, median
of 3), PE (ALL, its comparison window shared with PA's own window), unknown products, DDL columns.
These were run against the reviewed module first (evidence/phase3_step5_review_tests_before.txt).

Part A, choose_windows (pure Python). Every day has 1,000 events except 2025-02-19 (400, under
50% of its 15-day median) and 2025-03-05 (500, exactly 50%, so not low):
  P1 Wed 2025-03-12 14-16  wk1 03-05 used (50% is not under 50%); wk2 02-26 OTHER_PROMOTION (P2);
                           wk3 02-19 LOW_TRAFFIC; wk4-6 used; wk7-8 NOT_NEEDED
  P2 Wed 2025-02-26 10-12  wk1 02-19 LOW_TRAFFIC; wk2-5 used (P1 is later, so it never blocks P2);
                           wk6-8 NOT_NEEDED
  BF Fri 2025-11-28 whole day: wk1 used; wk2 11-14 OTHER_PROMOTION (P3); wk3-5 used; wk6-8 NOT_NEEDED;
                           each comparison window is a whole day
  P3 Fri 2025-11-14 20-22  wk1-4 used
  P4 Sat 2025-12-06 20-22  wk1 11-29 BLACK_FRIDAY_WEEK (BF+1); wk2-5 used
  P5 Mon 2025-12-08 18-20  wk1 12-01 BLACK_FRIDAY_WEEK (BF+3, last day); wk2 11-24 BLACK_FRIDAY_WEEK
                           (BF-4, first day); wk3-6 used
  P6 Tue 2024-10-22 12-14  wk1-3 used (wk3 = 2024-10-01, first history day); wk4-8 BEFORE_HISTORY
Stops (each alone -> PromoWindowError): a window crossing midnight; a window not on a whole minute.

Part B, window_measures / coded_measures / summarise (Spark, crafted frames):
  PA Fashion, Wed 2025-03-12 14:00-16:00, comparison windows wk1-4 used, wk5 skipped (100 views
  there must not count). In the window: views 1 (14:00:00 counts; 16:00:00, 13:59:59, another
  category and a search do not), cart adds 1, purchases 1. Lines: O1 Fashion 2x100-20 delivered
  plus a Groceries line (one order, other line not counted); O2 1x100-10 pending; O3 cancelled
  (nowhere); O4 returned (only in incl_returns); O5 coded, 30 s before the start (outside the
  window, in the coded figures); O6 uncoded Fashion 1x100 delivered.
    -> orders 3, net 370.00, incl_returns 460.00, pending 90.00, discount 30.00;
       coded_lines 3, coded_net 360.00, coded_discount 40.00, coded_lines_outside_window 1.
  Comparison windows: views 1, 2, 3, 10 and orders 1, 2, 3, 10 (GHS 100 each) -> median 2.5 and
  250.00; lift views -1.5 (-60.0%), orders 0.5 (20.0%), net 120.00 (48.0%); cart adds and
  purchases have comparison 0 -> lift 1, percent NULL.
  PB ALL, Fri 2025-11-28 whole day, no comparison window: views 2 (two categories), orders 1, net
  50.00 (line at 23:59:59); baseline_windows 0 and every comparison and lift NULL.
"""

import sys
from datetime import date, datetime as dt, timedelta
from decimal import Decimal as D

import jobs_path  # noqa: E402,F401  (work/jobs and work/tests on sys.path)

import config  # noqa: E402
from steps.promo_performance import coded_measures, summarise, window_measures  # noqa: E402
from steps.promo_performance import WINDOW_ROW_SCHEMA  # noqa: E402
try:  # added after the step-5 review; absent from the reviewed module, so recorded as a failure there
    from steps.promo_performance import PromoPerformanceError, require_known_products  # noqa: E402
except ImportError:
    require_known_products = None
from steps.promo_windows import Promo, PromoWindowError, choose_windows  # noqa: E402

failures: list[str] = []


def check(name: str, got, want) -> None:
    if got != want:
        failures.append(f"{name}: got {got!r}, want {want!r}")


# ---------- Part A: choose_windows ----------
HISTORY_START = date(2024, 10, 1)
DAILY = {HISTORY_START + timedelta(i): 1000 for i in range(500)}
DAILY[date(2025, 2, 19)] = 400
DAILY[date(2025, 3, 5)] = 500
DAILY[date(2025, 1, 8)] = 300            # low AND a promotion day (P8): LOW_TRAFFIC wins
PROMOS = [
    Promo("P1", dt(2025, 3, 12, 14), dt(2025, 3, 12, 16)),
    Promo("P2", dt(2025, 2, 26, 10), dt(2025, 2, 26, 12)),
    Promo("BF", dt(2025, 11, 28), dt(2025, 11, 29)),
    Promo("P3", dt(2025, 11, 14, 20), dt(2025, 11, 14, 22)),
    Promo("P4", dt(2025, 12, 6, 20), dt(2025, 12, 6, 22)),
    Promo("P5", dt(2025, 12, 8, 18), dt(2025, 12, 8, 20)),
    Promo("P6", dt(2024, 10, 22, 12), dt(2024, 10, 22, 14)),
    Promo("P7", dt(2025, 1, 15, 14), dt(2025, 1, 15, 16)),
    Promo("P8", dt(2025, 1, 8, 10), dt(2025, 1, 8, 12)),
]
U, N, O, L, B, H = "used", "NOT_NEEDED", "OTHER_PROMOTION", "LOW_TRAFFIC", "BLACK_FRIDAY_WEEK", "BEFORE_HISTORY"
WANT = {
    "P1": [U, O, L, U, U, U, N, O],
    "P2": [L, U, U, U, U, O, L, N],
    "BF": [U, O, U, U, U, N, N, N],
    "P3": [U, U, U, U, N, N, N, N],
    "P4": [B, U, U, U, U, N, N, N],
    "P5": [B, B, U, U, U, U, N, N],
    "P6": [U, U, U, H, H, H, H, H],
    "P7": [L, U, U, U, U, N, N, N],
    "P8": [U, U, U, U, N, N, N, N],
}
rows = choose_windows(PROMOS, DAILY, HISTORY_START)
for p in PROMOS:
    mine = sorted((r for r in rows if r["promo_code"] == p.promo_code), key=lambda r: r["weeks_before"])
    check(f"{p.promo_code} weeks", [r["weeks_before"] for r in mine], list(range(9)))
    own = mine[0]
    check(f"{p.promo_code} own window", (own["window_kind"], own["used"], own["window_start"], own["window_end"]),
          ("promotion", True, p.starts_at, p.ends_at))
    got = [U if r["used"] else r["skip_reason"] for r in mine[1:]]
    check(f"{p.promo_code} outcomes", got, WANT[p.promo_code])
    for r in mine[1:]:
        shift = timedelta(weeks=r["weeks_before"])
        if (r["window_start"], r["window_end"]) != (p.starts_at - shift, p.ends_at - shift):
            failures.append(f"{p.promo_code} wk{r['weeks_before']}: window not the same clock window")
        if r["used"] and r["skip_reason"] is not None:
            failures.append(f"{p.promo_code} wk{r['weeks_before']}: used with a skip reason")
low = next(r for r in rows if r["promo_code"] == "P1" and r["weeks_before"] == 3)
check("P1 wk3 day_events/median", (low["day_events"], low["day_median_15d"]), (400, 1000))

for bad, why in ((Promo("X1", dt(2025, 5, 5, 23), dt(2025, 5, 6, 1)), "crosses midnight"),
                 (Promo("X2", dt(2025, 5, 5, 14, 0, 30), dt(2025, 5, 5, 16)), "not on a whole minute"),
                 (Promo("X3", dt(2025, 5, 6), dt(2025, 5, 7)), "whole day not on a Friday")):
    try:
        choose_windows(PROMOS + [bad], DAILY, HISTORY_START)
        failures.append(f"stop {why}: no PromoWindowError")
    except PromoWindowError:
        pass

# Review finding R2: a day before the first day with events (but after HISTORY_START) has no data;
# it must be BEFORE_HISTORY, not a clean window of zeros.
late = {date(2024, 10, 10) + timedelta(i): 1000 for i in range(60)}
q = sorted((r for r in choose_windows([Promo("Q1", dt(2024, 10, 22, 12), dt(2024, 10, 22, 14))], late, HISTORY_START)
            if r["weeks_before"] > 0), key=lambda r: r["weeks_before"])
check("Q1 outcomes (data starts 2024-10-10)", [U if r["used"] else r["skip_reason"] for r in q], [U] + [H] * 7)

# ---------- Part B: measures and lift ----------
spark = config.spark_session("check_promo_performance")
products = spark.createDataFrame([(1, "Fashion"), (2, "Groceries")], "product_id int, category string")
promotions = spark.createDataFrame(
    [("PA", "Promo A", "Fashion", dt(2025, 3, 12, 14), dt(2025, 3, 12, 16), 120),
     ("PB", "Promo B", "ALL", dt(2025, 11, 28), dt(2025, 11, 29), 1440),
     ("PC", "Promo C", "Groceries", dt(2025, 3, 12, 18), dt(2025, 3, 12, 20), 120),
     ("PE", "Promo E", "ALL", dt(2025, 3, 19, 14), dt(2025, 3, 19, 16), 120)],
    "promo_code string, promo_name string, category string, starts_at timestamp, ends_at timestamp, window_minutes int")
WIN_SCHEMA = "promo_code string, weeks_before int, window_start timestamp, window_end timestamp, used boolean"
win = [("PA", 0, dt(2025, 3, 12, 14), dt(2025, 3, 12, 16), True),
       ("PB", 0, dt(2025, 11, 28), dt(2025, 11, 29), True)]
for k in range(1, 6):
    win.append(("PA", k, dt(2025, 3, 12, 14) - timedelta(weeks=k), dt(2025, 3, 12, 16) - timedelta(weeks=k), k < 5))
# PC: own window plus 3 comparisons, wk1 empty (no events, no lines); median of 3.
for k in range(0, 4):
    win.append(("PC", k, dt(2025, 3, 12, 18) - timedelta(weeks=k), dt(2025, 3, 12, 20) - timedelta(weeks=k), True))
# PE (ALL): its own window is empty; its one comparison window is PA's own window, shared:
# every row there counts for PE in all categories and for PA in Fashion only, once each.
win += [("PE", 0, dt(2025, 3, 19, 14), dt(2025, 3, 19, 16), True),
        ("PE", 1, dt(2025, 3, 12, 14), dt(2025, 3, 12, 16), True)]
windows = spark.createDataFrame(win, WIN_SCHEMA)

ev = [(dt(2025, 3, 12, 14), "page_view", 1), (dt(2025, 3, 12, 15, 59, 59), "cart_add", 1),
      (dt(2025, 3, 12, 16), "page_view", 1), (dt(2025, 3, 12, 13, 59, 59), "page_view", 1),
      (dt(2025, 3, 12, 14, 30), "page_view", 2), (dt(2025, 3, 12, 14, 30), "search", None),
      (dt(2025, 3, 12, 14, 31), "purchase", 1),
      (dt(2025, 11, 28, 10), "page_view", 1), (dt(2025, 11, 28, 10), "page_view", 2)]
LN = []


def line(order, product, qty, price, disc, code, ts, status):
    """Line 1 of an order (O1 also gets a line 2, appended directly)."""
    LN.append((order, 1, product, qty, D(price), D(disc), code, ts, status))


line("O1", 1, 2, "100.00", "20.00", "PA", dt(2025, 3, 12, 14, 10), "delivered")
LN.append(("O1", 2, 2, 1, D("50.00"), D("0.00"), None, dt(2025, 3, 12, 14, 10), "delivered"))
line("O2", 1, 1, "100.00", "10.00", "PA", dt(2025, 3, 12, 14, 20), "pending")
line("O3", 1, 1, "100.00", "10.00", "PA", dt(2025, 3, 12, 14, 30), "cancelled")
line("O4", 1, 1, "100.00", "10.00", "PA", dt(2025, 3, 12, 14, 40), "returned")
line("O5", 1, 1, "100.00", "10.00", "PA", dt(2025, 3, 12, 13, 59, 30), "delivered")
line("O6", 1, 1, "100.00", "0.00", None, dt(2025, 3, 12, 15), "delivered")
line("O7", 2, 1, "50.00", "0.00", None, dt(2025, 11, 28, 23, 59, 59), "delivered")
# PC (Groceries 18-20): own 1 view + 1 order of 50.00; wk1 nothing; wk2 3 and 3; wk3 1 and 1.
for k, n in ((0, 1), (2, 3), (3, 1)):
    day = dt(2025, 3, 12, 18, 30) - timedelta(weeks=k)
    for i in range(n):
        ev.append((day + timedelta(seconds=i), "page_view", 2))
        line(f"C{k}-{i}", 2, 1, "50.00", "0.00", None, day + timedelta(seconds=i), "delivered")
for k, n in ((1, 1), (2, 2), (3, 3), (4, 10), (5, 100)):
    day = dt(2025, 3, 12, 14, 5) - timedelta(weeks=k)
    for i in range(n):
        ev.append((day + timedelta(seconds=i), "page_view", 1))
        line(f"B{k}-{i}", 1, 1, "100.00", "0.00", None, day + timedelta(seconds=i), "delivered")
events = spark.createDataFrame(ev, "event_ts timestamp, event_type string, product_id int")
lines = spark.createDataFrame(LN, "order_id string, line_no int, product_id int, quantity int, "
                                  "unit_price_ghs decimal(12,2), discount_ghs decimal(12,2), promo_code string, "
                                  "order_ts timestamp, status string")

measured = {(r.promo_code, r.weeks_before): r.asDict()
            for r in window_measures(events, lines, products, promotions, windows).collect()}
check("measured windows", sorted(measured), [("PA", k) for k in range(5)] + [("PB", 0)]
      + [("PC", k) for k in range(4)] + [("PE", 0), ("PE", 1)])
pc1 = measured.get(("PC", 1), {})
check("PC wk1 empty window", (pc1.get("views"), pc1.get("orders"), pc1.get("net_revenue_ghs")), (0, 0, D("0.00")))
pe1 = measured.get(("PE", 1), {})
check("PE wk1 = PA window, all categories", {k: pe1.get(k) for k in (
    "views", "cart_adds", "purchases", "orders", "net_revenue_ghs", "net_revenue_incl_returns_ghs", "discount_ghs")},
    {"views": 2, "cart_adds": 1, "purchases": 1, "orders": 3, "net_revenue_ghs": D("420.00"),
     "net_revenue_incl_returns_ghs": D("510.00"), "discount_ghs": D("30.00")})
pa = measured.get(("PA", 0), {})
check("PA window", {k: pa.get(k) for k in ("views", "cart_adds", "purchases", "orders", "net_revenue_ghs",
                                           "net_revenue_incl_returns_ghs", "pending_net_revenue_ghs", "discount_ghs")},
      {"views": 1, "cart_adds": 1, "purchases": 1, "orders": 3, "net_revenue_ghs": D("370.00"),
       "net_revenue_incl_returns_ghs": D("460.00"), "pending_net_revenue_ghs": D("90.00"), "discount_ghs": D("30.00")})
check("PA wk4 window", (measured.get(("PA", 4), {}).get("views"), measured.get(("PA", 4), {}).get("orders")), (10, 10))

coded = {r.promo_code: r.asDict() for r in coded_measures(lines, promotions).collect()}
check("PA coded", {k: coded.get("PA", {}).get(k) for k in ("coded_lines", "coded_net_revenue_ghs",
                                                          "coded_discount_ghs", "coded_lines_outside_window")},
      {"coded_lines": 3, "coded_net_revenue_ghs": D("360.00"), "coded_discount_ghs": D("40.00"),
       "coded_lines_outside_window": 1})
check("PB coded", coded.get("PB", {}).get("coded_lines"), 0)

perf = {r.promo_code: r.asDict() for r in summarise(promotions, window_measures(
    events, lines, products, promotions, windows), coded_measures(lines, promotions)).collect()}
a, b = perf.get("PA", {}), perf.get("PB", {})
c, e = perf.get("PC", {}), perf.get("PE", {})
check("PC median of 3 incl. an empty window", {k: c.get(k) for k in (
    "baseline_windows", "base_views", "base_orders", "base_net_revenue_ghs", "lift_net_revenue_ghs",
    "lift_net_revenue_ghs_pct")},
    {"baseline_windows": 3, "base_views": D("1.0"), "base_orders": D("1.0"), "base_net_revenue_ghs": D("50.00"),
     "lift_net_revenue_ghs": D("0.00"), "lift_net_revenue_ghs_pct": D("0.0")})
check("PE empty own window, one comparison", {k: e.get(k) for k in (
    "views", "net_revenue_ghs", "baseline_windows", "base_views", "lift_views", "lift_views_pct",
    "base_net_revenue_ghs", "lift_net_revenue_ghs")},
    {"views": 0, "net_revenue_ghs": D("0.00"), "baseline_windows": 1, "base_views": D("2.0"),
     "lift_views": D("-2.0"), "lift_views_pct": D("-100.0"), "base_net_revenue_ghs": D("420.00"),
     "lift_net_revenue_ghs": D("-420.00")})
check("PA lift", {k: a.get(k) for k in ("baseline_windows", "base_views", "lift_views", "lift_views_pct",
                                        "base_orders", "lift_orders", "lift_orders_pct", "base_net_revenue_ghs",
                                        "lift_net_revenue_ghs", "lift_net_revenue_ghs_pct", "base_cart_adds",
                                        "lift_cart_adds", "lift_cart_adds_pct", "lift_purchases_pct")},
      {"baseline_windows": 4, "base_views": D("2.5"), "lift_views": D("-1.5"), "lift_views_pct": D("-60.0"),
       "base_orders": D("2.5"), "lift_orders": D("0.5"), "lift_orders_pct": D("20.0"),
       "base_net_revenue_ghs": D("250.00"), "lift_net_revenue_ghs": D("120.00"),
       "lift_net_revenue_ghs_pct": D("48.0"), "base_cart_adds": D("0.0"), "lift_cart_adds": D("1.0"),
       "lift_cart_adds_pct": None, "lift_purchases_pct": None})
check("PA coded in perf", (a.get("coded_lines"), a.get("coded_lines_outside_window")), (3, 1))
check("PB", {k: b.get(k) for k in ("views", "orders", "net_revenue_ghs", "baseline_windows", "base_views",
                                   "lift_views", "lift_net_revenue_ghs", "lift_orders_pct")},
      {"views": 2, "orders": 1, "net_revenue_ghs": D("50.00"), "baseline_windows": 0, "base_views": None,
       "lift_views": None, "lift_net_revenue_ghs": None, "lift_orders_pct": None})

# Review finding R1: an event or a line whose product is not in products must stop the run.
if require_known_products is None:
    failures.append("require_known_products missing (unknown products would vanish silently)")
else:
    require_known_products(events, lines, products)          # crafted frames: all known, must pass
    for what, ev_x, ln_x in (
            ("event", events.union(spark.createDataFrame([(dt(2025, 3, 12, 14, 1), "page_view", 99)], events.schema)), lines),
            ("line", events, lines.union(spark.createDataFrame(
                [("Z1", 1, 99, 1, D("10.00"), D("0.00"), None, dt(2025, 3, 12, 14, 1), "delivered")], lines.schema)))):
        try:
            require_known_products(ev_x, ln_x, products)
            failures.append(f"unknown product on an {what}: no PromoPerformanceError")
        except PromoPerformanceError:
            pass

# The DDL must declare exactly the columns the job writes (review finding 6).
import re  # noqa: E402
from pathlib import Path  # noqa: E402
LINEAGE = ["events_snapshot_id", "order_lines_snapshot_id", "loaded_run_id"]
DDL = Path("/home/jovyan/work/jobs/ddl")
ddl_cols = lambda name: re.findall(r"^  (\w+)\s+[A-Z]", (DDL / f"{name}.sql").read_text(), flags=re.M)
measured_df = window_measures(events, lines, products, promotions, windows)
window_cols = [f.split()[0] for f in WINDOW_ROW_SCHEMA.split(", ")] + measured_df.columns[2:] + LINEAGE
perf_cols = summarise(promotions, measured_df, coded_measures(lines, promotions)).columns + LINEAGE
check("promo_windows DDL columns", sorted(ddl_cols("promo_windows")), sorted(window_cols))
check("promo_performance DDL columns", sorted(ddl_cols("promo_performance")), sorted(perf_cols))

spark.stop()
if failures:
    print("FAIL")
    for f in failures:
        print("  ", f)
    sys.exit(1)
print("PASS: choose_windows 9 promotions + data starting late + 3 stops; measures, coded figures and lift "
      "on 4 crafted promotions (empty and shared windows); unknown products stop; DDL columns match")
