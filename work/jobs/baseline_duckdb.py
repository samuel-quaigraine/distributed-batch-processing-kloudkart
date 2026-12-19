"""baseline_duckdb.py: the corrected promotion table on one machine, with DuckDB (decision 4.d1).

    python /home/jovyan/work/jobs/baseline_duckdb.py --data /home/jovyan/data/history \
        --out /home/jovyan/work/reports/promo_duckdb_history.csv --memory-limit 1500MB --threads 2

The like-for-like single-machine competitor for ADR-005: from the raw exports to the same table as
lake.<ns>.promo_performance, under the same rules as the Spark pipeline, in one process. Proved equal
by work/tests/check_duckdb_equals_spark.py; a timing counts only where that check passes.

Rules reproduced (the Spark code named is the reference):
  * events (steps/load_events.py): event names mapped per platform, an unknown name stops; NULL id or
    time dropped; times outside [HISTORY_START, HISTORY_END_EXCLUSIVE) dropped; repeats of an
    event_id counted once (F-05). Old times are read as UTC (A7).
  * order lines (steps/load_order_lines.py): newest export per (order_id, line_no) wins (F-01), a tie
    stops; order time from the earliest purchase event (F-02) with the app -1 h fallback in the shift
    range, an unexplained gap stops; lines outside the history dropped.
  * corrections (steps/apply_corrections.py): applied to the kept line, replacing the discount; no
    match, invalid text, a value above the line value, or a value equal to the current discount do
    not apply; repeats apply once; two values for one line, or a current discount that is not 0, stop.
  * windows (steps/promo_windows.py, imported unchanged) and measures, medians and lift
    (steps/promo_performance.py, ADR-001, ADR-002).
Assumption, checked by the equality test: copies of one event_id share their time, so counting
distinct ids per day equals Spark's keep-the-first-copy (every pair is identical, F-05).

Memory (decision 4.d2): the repeat check runs one month at a time. The events are written once to
--temp-dir, split by month, then each month is de-duplicated on its own. A repeat is an identical
row, so it has the same time and lands in the same month: the result equals a whole-history check,
and memory is bounded by the largest month. The whole-history check ran out of 1.3 GiB at 3x
(evidence/phase4_duckdb_scale_3.0x_r1.log). DuckDB also spills to --temp-dir past --memory-limit;
set the limit below the container's (the laptop has 2 GiB). The run's own folder is removed at the end. DuckDB comes from work/.alt-libs (pinned in work/requirements-alt.txt, git-ignored).
Edge cases: any stop rule above raises BaselineStopError and writes nothing; a window with no rows
measures 0; a promotion with no comparison window, or a comparison value of 0, gets an empty lift %.
"""

import argparse
import csv
import shutil
import sys
import tempfile
from datetime import date, datetime
from pathlib import Path

import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / ".alt-libs"))   # work/.alt-libs
sys.path.insert(0, str(Path(__file__).resolve().parent))

import duckdb  # noqa: E402

from common.logs import get_logger, step  # noqa: E402
from duckdb_events import (HISTORY_END_EXCLUSIVE, HISTORY_START, BaselineStopError,  # noqa: E402,F401
                           dedup_events_by_month, load_events, require_none)
from steps.promo_windows import Promo, choose_windows  # noqa: E402

log = get_logger("baseline_duckdb")
SHIFT_START, SHIFT_END, SHIFT_SECONDS, TOLERANCE_SECONDS = "2025-03-01", "2026-05-01", 3600, 120
PLAIN_AMOUNT = r"^[0-9]+(\.[0-9]{1,2})?$"
MEASURES = ("views", "cart_adds", "purchases", "orders", "net_revenue_ghs")
OUT_COLUMNS = ["promo_code", "promo_name", "category", "starts_at", "ends_at", "window_minutes", "baseline_windows",
               *[c for m in MEASURES for c in (m, f"base_{m}", f"lift_{m}", f"lift_{m}_pct")],
               "net_revenue_incl_returns_ghs", "pending_net_revenue_ghs", "discount_ghs", "coded_lines",
               "coded_net_revenue_ghs", "coded_discount_ghs", "coded_lines_outside_window"]


def order_files(data: Path) -> dict[str, list[str]]:
    """Order exports grouped by their customer_id type (the two contracts differ only there)."""
    groups: dict[str, list[str]] = {}
    for p in sorted((data / "orders").glob("export_date=*/*.parquet")):
        kind = str(pq.read_schema(p).field("customer_id").type)
        groups.setdefault(kind, []).append(str(p))
    return groups


def load_lines(con, data: Path) -> None:
    """Table lines: kept order lines with the corrected order time (before Finance's corrections)."""
    cols = "order_id, line_no, product_id, quantity, unit_price_ghs, discount_ghs, promo_code, order_ts, channel, status, exported_at"
    union = " UNION ALL ".join(f"SELECT {cols} FROM read_parquet({paths!r}, hive_partitioning = false)"
                               for paths in order_files(data).values())
    con.execute(f"CREATE VIEW raw_lines AS SELECT * FROM ({union}) WHERE order_id IS NOT NULL AND line_no IS NOT NULL "
                "AND order_ts IS NOT NULL AND exported_at IS NOT NULL")
    require_none(con, "SELECT r.order_id, r.line_no FROM raw_lines r JOIN (SELECT order_id, line_no, "
                      "max(exported_at) AS newest FROM raw_lines GROUP BY ALL) n "
                      "ON r.order_id = n.order_id AND r.line_no = n.line_no AND r.exported_at = n.newest "
                      "GROUP BY ALL HAVING count(*) > 1",
                 "lines with two copies in their newest export (F-01 tie)")
    con.execute("CREATE TABLE purchase AS SELECT order_id, min(ts) AS pts FROM ev "
                "WHERE event_type = 'purchase' AND order_id IS NOT NULL GROUP BY order_id")
    con.execute(f"""
        CREATE TABLE timed AS
        SELECT l.*, epoch(l.order_ts) - epoch(p.pts) AS gap, p.pts,
               l.order_ts - INTERVAL 1 HOUR AS raw_minus_1h
        FROM raw_lines l LEFT JOIN purchase p USING (order_id)
        QUALIFY row_number() OVER (PARTITION BY l.order_id, l.line_no ORDER BY l.exported_at DESC) = 1""")
    in_shift = "BETWEEN TIMESTAMP '{0}' AND TIMESTAMP '{1}' - INTERVAL 1 MICROSECOND".format(SHIFT_START, SHIFT_END)
    shifted = f"channel = 'app' AND pts {in_shift} AND abs(gap - {SHIFT_SECONDS}) <= {TOLERANCE_SECONDS}"
    con.execute(f"""
        CREATE TABLE timed_rule AS SELECT *, CASE
            WHEN pts IS NOT NULL AND abs(gap) <= {TOLERANCE_SECONDS} THEN pts
            WHEN pts IS NOT NULL AND {shifted} THEN pts
            WHEN pts IS NOT NULL THEN NULL
            WHEN channel = 'app' AND raw_minus_1h {in_shift} THEN raw_minus_1h
            ELSE order_ts END AS fixed_ts, pts IS NOT NULL AS has_event FROM timed""")
    require_none(con, "SELECT 1 FROM timed_rule WHERE has_event AND fixed_ts IS NULL",
                 "order lines whose purchase-event gap fits no rule (decision 3.6)")
    con.execute(f"""
        CREATE TABLE lines AS
        SELECT order_id, line_no, product_id, quantity, unit_price_ghs, discount_ghs, promo_code, status, fixed_ts AS order_ts
        FROM timed_rule WHERE fixed_ts >= TIMESTAMP '{HISTORY_START}' AND fixed_ts < TIMESTAMP '{HISTORY_END_EXCLUSIVE}'""")


def apply_corrections(con, data: Path) -> int:
    """Replace discount_ghs on the lines Finance corrected; returns the lines changed."""
    con.execute(f"""
        CREATE TABLE corr AS
        SELECT c.order_id, TRY_CAST(c.line_no AS INTEGER) AS line_no, CAST(c.correct_discount_ghs AS DECIMAL(12,2)) AS value,
               l.discount_ghs AS current, l.quantity * l.unit_price_ghs AS line_value
        FROM read_csv('{data}/corrections/finance_corrections.csv', header = true, all_varchar = true) c
        JOIN lines l ON l.order_id = c.order_id AND l.line_no = TRY_CAST(c.line_no AS INTEGER)
        WHERE c.line_no SIMILAR TO '[0-9]+' AND c.correct_discount_ghs SIMILAR TO '{PLAIN_AMOUNT[1:-1]}'""")
    require_none(con, "SELECT order_id, line_no FROM corr GROUP BY ALL HAVING count(DISTINCT value) > 1",
                 "lines with two different correction values")
    con.execute("CREATE TABLE to_apply AS SELECT DISTINCT order_id, line_no, value, current FROM corr "
                "WHERE value <= line_value AND value IS DISTINCT FROM current")
    require_none(con, "SELECT 1 FROM to_apply WHERE current IS NULL OR current <> 0",
                 "corrected lines whose current discount is not 0 (replace or add is unsettled, A8)")
    n = con.execute("SELECT count(*) FROM to_apply").fetchone()[0]
    con.execute("UPDATE lines SET discount_ghs = t.value FROM to_apply t "
                "WHERE lines.order_id = t.order_id AND lines.line_no = t.line_no")
    return n


def load_reference(con, data: Path) -> list[Promo]:
    con.execute(f"CREATE TABLE products AS SELECT product_id, category FROM read_parquet('{data}/reference/products.parquet')")
    con.execute(f"""
        CREATE TABLE promotions AS
        SELECT promo_code, promo_name, category,
               strptime(starts_at_local, '%Y-%m-%d %H:%M') AS starts_at, strptime(ends_at_local, '%Y-%m-%d %H:%M') AS ends_at
        FROM read_csv('{data}/reference/promotions.csv', header = true, all_varchar = true)""")
    require_none(con, "SELECT 1 FROM ev WHERE event_type IN ('page_view', 'cart_add', 'purchase') "
                      "AND product_id NOT IN (SELECT product_id FROM products)", "funnel events with an unknown product")
    require_none(con, "SELECT 1 FROM lines WHERE product_id NOT IN (SELECT product_id FROM products)",
                 "order lines with an unknown product")
    return [Promo(c, s, e) for c, s, e in con.execute("SELECT promo_code, starts_at, ends_at FROM promotions").fetchall()]


def measure_windows(con, rows: list[dict]) -> None:
    """Table m: measures of every used window (one row per promo_code, weeks_before)."""
    con.execute("CREATE TABLE w (promo_code VARCHAR, weeks_before INTEGER, window_start TIMESTAMP, window_end TIMESTAMP)")
    con.executemany("INSERT INTO w VALUES (?, ?, ?, ?)",
                    [(r["promo_code"], r["weeks_before"], r["window_start"], r["window_end"]) for r in rows if r["used"]])
    con.execute("CREATE TABLE wc AS SELECT w.*, p.category, CAST(window_start AS DATE) AS day FROM w JOIN promotions p USING (promo_code)")
    in_window = ("CAST({t} AS DATE) = wc.day AND {t} >= wc.window_start AND {t} < wc.window_end "
                 "AND (wc.category = 'ALL' OR wc.category = pr.category)")
    con.execute(f"""
        CREATE TABLE ev_m AS
        SELECT wc.promo_code, wc.weeks_before, count(*) FILTER (event_type = 'page_view') AS views,
               count(*) FILTER (event_type = 'cart_add') AS cart_adds, count(*) FILTER (event_type = 'purchase') AS purchases
        FROM (SELECT event_id, event_type, ts, product_id FROM evd
              WHERE event_type IN ('page_view', 'cart_add', 'purchase') AND CAST(ts AS DATE) IN (SELECT day FROM wc)) e
        JOIN products pr USING (product_id) JOIN wc ON {in_window.format(t='e.ts')}
        GROUP BY ALL""")
    net, counted = "quantity * unit_price_ghs - discount_ghs", "status IN ('delivered', 'pending')"
    con.execute(f"""
        CREATE TABLE ln_m AS
        SELECT wc.promo_code, wc.weeks_before, count(DISTINCT l.order_id) FILTER ({counted}) AS orders,
               coalesce(sum({net}) FILTER ({counted}), 0) AS net_revenue_ghs,
               coalesce(sum({net}) FILTER ({counted} OR status = 'returned'), 0) AS net_revenue_incl_returns_ghs,
               coalesce(sum({net}) FILTER (status = 'pending'), 0) AS pending_net_revenue_ghs,
               coalesce(sum(discount_ghs) FILTER ({counted}), 0) AS discount_ghs
        FROM lines l JOIN products pr USING (product_id) JOIN wc ON {in_window.format(t='l.order_ts')}
        GROUP BY ALL""")
    con.execute("""
        CREATE TABLE m AS
        SELECT w.promo_code, w.weeks_before, coalesce(views, 0) AS views, coalesce(cart_adds, 0) AS cart_adds,
               coalesce(purchases, 0) AS purchases, coalesce(orders, 0) AS orders,
               coalesce(net_revenue_ghs, 0) AS net_revenue_ghs, coalesce(net_revenue_incl_returns_ghs, 0) AS net_revenue_incl_returns_ghs,
               coalesce(pending_net_revenue_ghs, 0) AS pending_net_revenue_ghs, coalesce(ln_m.discount_ghs, 0) AS discount_ghs
        FROM w LEFT JOIN ev_m USING (promo_code, weeks_before) LEFT JOIN ln_m USING (promo_code, weeks_before)""")


def summarise(con) -> list[tuple]:
    """One row per promotion, columns as promo_performance (steps/promo_performance.summarise)."""
    # Spark's rule (F.round(F.median(m), 2)): the median is a double, rounded half up from its shortest
    # decimal text: "2845.495" -> 2845.50, "2622.9849999999997" -> 2622.98. Scale 18 keeps all 17 digits;
    # rounding the double directly, an exact decimal, or scale 10 each differ from Spark by 0.01 on some
    # promotions (evidence/phase4_duckdb_equals_spark_run2..6_*).
    base = ", ".join(f"round(quantile_cont({m}::DOUBLE, 0.5)::VARCHAR::DECIMAL(38,18), 2) AS base_{m}" for m in MEASURES)
    lifts = []
    for m in MEASURES:
        kind = "DECIMAL(16,2)" if m.endswith("_ghs") else "DECIMAL(14,1)"
        lifts += [f"o.{m}", f"CAST(b.base_{m} AS {kind})", f"CAST(o.{m} - b.base_{m} AS {kind})",
                  f"CAST(CASE WHEN b.base_{m} <> 0 THEN round(100 * (o.{m} - b.base_{m}) / b.base_{m}, 1) END AS DECIMAL(10,1))"]
    net = "quantity * unit_price_ghs - discount_ghs"
    return con.execute(f"""
        WITH o AS (SELECT * FROM m WHERE weeks_before = 0),
             b AS (SELECT promo_code, count(*) AS n, {base} FROM m WHERE weeks_before > 0 GROUP BY promo_code),
             c AS (SELECT p.promo_code, count(l.promo_code) AS coded_lines, coalesce(sum({net}), 0) AS coded_net,
                          coalesce(sum(l.discount_ghs), 0) AS coded_disc,
                          count(l.promo_code) FILTER (NOT (l.order_ts >= p.starts_at AND l.order_ts < p.ends_at)) AS outside
                   FROM promotions p LEFT JOIN lines l ON l.promo_code = p.promo_code AND l.status IN ('delivered', 'pending')
                   GROUP BY p.promo_code)
        SELECT p.promo_code, p.promo_name, p.category, strftime(p.starts_at, '%Y-%m-%d %H:%M:%S'),
               strftime(p.ends_at, '%Y-%m-%d %H:%M:%S'), CAST(date_diff('minute', p.starts_at, p.ends_at) AS INTEGER),
               coalesce(b.n, 0), {", ".join(lifts)},
               CAST(o.net_revenue_incl_returns_ghs AS DECIMAL(16,2)), CAST(o.pending_net_revenue_ghs AS DECIMAL(16,2)),
               CAST(o.discount_ghs AS DECIMAL(16,2)), c.coded_lines, CAST(c.coded_net AS DECIMAL(16,2)),
               CAST(c.coded_disc AS DECIMAL(16,2)), c.outside
        FROM promotions p LEFT JOIN o USING (promo_code) LEFT JOIN b USING (promo_code) LEFT JOIN c USING (promo_code)
        ORDER BY p.promo_code""").fetchall()


def run(data: Path, out: Path, memory_limit: str, threads: int, temp_dir: str) -> dict:
    Path(temp_dir).mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="kk_duckdb_", dir=temp_dir))
    try:
        return run_in(data, out, memory_limit, threads, work)
    finally:
        shutil.rmtree(work, ignore_errors=True)


def run_in(data: Path, out: Path, memory_limit: str, threads: int, work: Path) -> dict:
    con = duckdb.connect()
    for setting in (f"SET memory_limit = '{memory_limit}'", f"SET threads = {threads}", f"SET temp_directory = '{work / 'spill'}'",
                    "SET TimeZone = 'UTC'", "SET preserve_insertion_order = false"):
        con.execute(setting)
    with step(log, "events") as s:
        load_events(con, data)
        daily = dedup_events_by_month(con, work)
        s.update(days=len(daily), events=sum(daily.values()))
    with step(log, "order lines") as s:
        load_lines(con, data)
        s.update(lines=con.execute("SELECT count(*) FROM lines").fetchone()[0])
    with step(log, "corrections") as s:
        s.update(applied=apply_corrections(con, data))
    with step(log, "windows and lift") as s:
        promos = load_reference(con, data)
        rows = choose_windows(promos, daily, date.fromisoformat(HISTORY_START))
        measure_windows(con, rows)
        result = summarise(con)
        s.update(promotions=len(result), comparison_windows_used=sum(r[6] for r in result))
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(OUT_COLUMNS)
        writer.writerows(["" if v is None else v for v in r] for r in result)
    return {"promotions": len(result), "out": str(out)}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--data", required=True, type=Path)
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument("--memory-limit", required=True, help="below the container's limit, e.g. 1500MB on the 2 GiB laptop")
    ap.add_argument("--threads", required=True, type=int, help="the container's CPUs")
    ap.add_argument("--temp-dir", default="/tmp/duckdb_spill", help="work and spill folder, inside the container; needs ~1 GB free per 100M events [guess]")
    args = ap.parse_args()
    log.info("start %s duckdb %s memory_limit=%s threads=%d at %s", args.data, duckdb.__version__,
             args.memory_limit, args.threads, datetime.now().isoformat(timespec="seconds"))
    with step(log, "promo report (duckdb)") as s:
        s.update(run(args.data, args.out, args.memory_limit, args.threads, args.temp_dir))
    return 0


if __name__ == "__main__":
    sys.exit(main())
