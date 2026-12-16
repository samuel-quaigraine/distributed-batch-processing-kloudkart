"""Promotion lift (Phase 3 step 5): promo_windows and promo_performance from the curated tables.

Rules: ADR-001 (net revenue = delivered + pending lines; returns and pending also stored) and
ADR-002 (category in the window, by event time; median of the comparison windows chosen in
steps/promo_windows.py). Built-in Spark functions only over events and order lines.

Inputs are read at one snapshot each (events, order_lines), recorded in both tables, so the
result names the data it came from. Writes: lake.<ns>.promo_windows, then
lake.<ns>.promo_performance, each replaced whole (rerun-safe; two commits, so a reader between
them can see new windows beside the previous lift for a moment).
Checks before any write (PromoPerformanceError): every event and order line has a product in
products (the category join would drop it silently; step-5 review, R1); one row per promotion;
exactly one own window each; at most WINDOWS_USED comparison windows used; coded lines in the
table equal an independent count of coded order lines. A write also stops if the frame's columns
differ from the table's (a stale table from an older DDL would drop a column silently).
Edge cases: a window with no events or lines measures 0; a promotion with no comparison
window, or a comparison value of 0, gets NULL lift (percent); FREEGIFT is not a promotion and
never counts as coded (it is not in promotions).
"""

from datetime import date

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

import config
from common.lake import current_snapshot, ensure_table, replace_all, sync_column_comments
from steps.promo_windows import WINDOWS_USED, Promo, choose_windows

COUNTED = ("delivered", "pending")                 # ADR-001 headline
FUNNEL = {"views": "page_view", "cart_adds": "cart_add", "purchases": "purchase"}
MEASURES = ("views", "cart_adds", "purchases", "orders", "net_revenue_ghs")
MONEY, COUNT_BASE, PCT = "decimal(16,2)", "decimal(14,1)", "decimal(10,1)"
WINDOW_KEYS = ("promo_code", "weeks_before", "window_start", "window_end")
LINEAGE_COLUMNS = ("events_snapshot_id", "order_lines_snapshot_id", "loaded_run_id")
# Rows from steps/promo_windows.choose_windows (its _row), field for field.
WINDOW_ROW_SCHEMA = ("promo_code string, window_kind string, weeks_before int, window_start timestamp, "
                     "window_end timestamp, used boolean, skip_reason string, day_events bigint, day_median_15d bigint")


class PromoPerformanceError(RuntimeError):
    """A consistency check failed before writing. Nothing has been written."""


def _net() -> Column:
    """Revenue net of discount of one order line (ADR-001)."""
    return F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs")


def _sum_if(cond: Column, value: Column) -> Column:
    return F.coalesce(F.sum(F.when(cond, value)), F.lit(0)).cast(MONEY)


def _in_window(ts: str) -> Column:
    """Same day (equi-join key) and inside [window_start, window_end); category ALL takes every category."""
    return ((F.to_date(F.col(ts)) == F.col("w.window_day"))
            & (F.col(ts) >= F.col("w.window_start")) & (F.col(ts) < F.col("w.window_end"))
            & ((F.col("w.category") == "ALL") | (F.col("w.category") == F.col("product_category"))))


def window_measures(events: DataFrame, lines: DataFrame, products: DataFrame,
                    promotions: DataFrame, windows: DataFrame) -> DataFrame:
    """Measures of every used window: one row per (promo_code, weeks_before)."""
    w = (windows.where("used").select(*WINDOW_KEYS)
         .join(promotions.select("promo_code", "category"), "promo_code")
         .withColumn("window_day", F.to_date("window_start")).alias("w"))
    cats = F.broadcast(products.select("product_id", F.col("category").alias("product_category")))
    ev = (events.where(F.col("event_type").isin(*FUNNEL.values()))
          .select("event_ts", "event_type", "product_id").join(cats, "product_id"))
    ev_m = (ev.join(F.broadcast(w), _in_window("event_ts"))
            .groupBy("promo_code", "weeks_before")
            .agg(*[F.sum(F.when(F.col("event_type") == t, 1).otherwise(0)).alias(m) for m, t in FUNNEL.items()]))
    # promo_code is left out: the window, not the code, decides membership (ADR-002, alternative C).
    ln = (lines.join(cats, "product_id")
          .select("order_id", "product_category", "order_ts", "status", "discount_ghs", _net().alias("_net")))
    counted = F.col("status").isin(*COUNTED)
    ln_m = (ln.join(F.broadcast(w), _in_window("order_ts"))
            .groupBy("promo_code", "weeks_before")
            .agg(F.countDistinct(F.when(counted, F.col("order_id"))).alias("orders"),
                 _sum_if(counted, F.col("_net")).alias("net_revenue_ghs"),
                 _sum_if(counted | (F.col("status") == "returned"), F.col("_net")).alias("net_revenue_incl_returns_ghs"),
                 _sum_if(F.col("status") == "pending", F.col("_net")).alias("pending_net_revenue_ghs"),
                 _sum_if(counted, F.col("discount_ghs")).alias("discount_ghs")))
    keys = w.select("promo_code", "weeks_before")
    out = keys.join(ev_m, ["promo_code", "weeks_before"], "left").join(ln_m, ["promo_code", "weeks_before"], "left")
    zero_counts = {c: 0 for c in ("views", "cart_adds", "purchases", "orders")}
    zero_money = {c: 0 for c in ("net_revenue_ghs", "net_revenue_incl_returns_ghs", "pending_net_revenue_ghs",
                                 "discount_ghs")}
    out = out.fillna({**zero_counts, **zero_money})
    return out.select("promo_code", "weeks_before", *[F.col(c).cast("bigint").alias(c) for c in zero_counts],
                      *[F.col(c).cast(MONEY).alias(c) for c in zero_money])


def require_known_products(events: DataFrame, lines: DataFrame, products: DataFrame) -> None:
    """Stop if a funnel event or an order line names a product missing from products (or none)."""
    known = products.select("product_id")
    ev = events.where(F.col("event_type").isin(*FUNNEL.values())).join(known, "product_id", "left_anti").count()
    ln = lines.join(known, "product_id", "left_anti").count()
    if ev or ln:
        raise PromoPerformanceError(f"products missing from the catalogue: {ev} funnel events, {ln} order lines; "
                                    "they would drop out of every window")


def coded_measures(lines: DataFrame, promotions: DataFrame) -> DataFrame:
    """Per promotion: its own coded lines (counted statuses), their net and discount, and how many
    fall outside its window by event time (ADR-002, alternative D)."""
    p = promotions.select("promo_code", "starts_at", "ends_at")
    coded = (lines.where(F.col("status").isin(*COUNTED)).join(p, "promo_code")
             .withColumn("_outside", ~((F.col("order_ts") >= F.col("starts_at")) & (F.col("order_ts") < F.col("ends_at"))))
             .groupBy("promo_code")
             .agg(F.count(F.lit(1)).alias("coded_lines"), F.sum(_net()).alias("coded_net_revenue_ghs"),
                  F.sum("discount_ghs").alias("coded_discount_ghs"),
                  F.sum(F.col("_outside").cast("int")).alias("coded_lines_outside_window")))
    out = p.select("promo_code").join(coded, "promo_code", "left").fillna(0)
    return out.select("promo_code", F.col("coded_lines").cast("bigint"),
                      F.col("coded_net_revenue_ghs").cast(MONEY), F.col("coded_discount_ghs").cast(MONEY),
                      F.col("coded_lines_outside_window").cast("bigint"))


def _lift_columns(m: str) -> list[Column]:
    base_type = MONEY if m.endswith("_ghs") else COUNT_BASE
    base, own = F.col(f"base_{m}"), F.col(m)
    return [base.cast(base_type).alias(f"base_{m}"), (own - base).cast(base_type).alias(f"lift_{m}"),
            F.when(base != 0, F.round(F.lit(100) * (own - base) / base, 1)).cast(PCT).alias(f"lift_{m}_pct")]


def summarise(promotions: DataFrame, measured: DataFrame, coded: DataFrame) -> DataFrame:
    """One row per promotion: own measures, median of the comparison windows, lift and lift %."""
    own = measured.where("weeks_before = 0").drop("weeks_before")
    base = (measured.where("weeks_before > 0").groupBy("promo_code")
            .agg(F.count(F.lit(1)).alias("baseline_windows"),
                 *[F.round(F.median(m), 2).alias(f"base_{m}") for m in MEASURES]))
    joined = (promotions.select("promo_code", "promo_name", "category", "starts_at", "ends_at", "window_minutes")
              .join(own, "promo_code", "left").join(base, "promo_code", "left").join(coded, "promo_code", "left"))
    lifts = [c for m in MEASURES for c in [F.col(m)] + _lift_columns(m)]
    return joined.select("promo_code", "promo_name", "category", "starts_at", "ends_at", "window_minutes",
                         F.coalesce("baseline_windows", F.lit(0)).cast("int").alias("baseline_windows"), *lifts,
                         "net_revenue_incl_returns_ghs", "pending_net_revenue_ghs", "discount_ghs",
                         "coded_lines", "coded_net_revenue_ghs", "coded_discount_ghs", "coded_lines_outside_window")


def _read(spark: SparkSession, ns: str) -> dict:
    snaps = {t: current_snapshot(spark, f"{ns}.{t}") for t in ("events", "order_lines")}
    empty = [t for t, s in snaps.items() if s is None]
    if empty:
        raise PromoPerformanceError(f"{ns}: {empty} never written; build them before the promotion lift")
    return {"snapshots": snaps,
            "events": spark.sql(f"SELECT event_ts, event_type, product_id FROM {ns}.events "
                                f"VERSION AS OF {snaps['events']}"),
            "lines": spark.sql(f"SELECT order_id, product_id, quantity, unit_price_ghs, discount_ghs, promo_code, "
                               f"order_ts, status FROM {ns}.order_lines VERSION AS OF {snaps['order_lines']}"),
            "products": spark.table(f"{ns}.products"), "promotions": spark.table(f"{ns}.promotions")}


def _freeze(spark: SparkSession, df: DataFrame) -> DataFrame:
    """Collect a small result (a few hundred rows) so both writes and the checks read the same rows."""
    return spark.createDataFrame(df.collect(), df.schema)


def _check(perf: list, windows: list, promotions: int, coded_total: int, coded_independent: int) -> None:
    """Consistency checks on the computed rows; any failure stops before a write."""
    own = [w for w in windows if w["weeks_before"] == 0]
    problems = []
    if len(perf) != promotions or len({r.promo_code for r in perf}) != promotions:
        problems.append(f"{len(perf)} result rows for {promotions} promotions")
    if len(own) != promotions:
        problems.append(f"{len(own)} own windows for {promotions} promotions")
    if any(r.baseline_windows > WINDOWS_USED for r in perf):
        problems.append(f"a promotion uses more than {WINDOWS_USED} comparison windows")
    if coded_total != coded_independent:
        problems.append(f"coded lines {coded_total} in the table, {coded_independent} in order_lines")
    if problems:
        raise PromoPerformanceError("; ".join(problems))


def _write(spark: SparkSession, ns: str, df: DataFrame, name: str, lineage: dict) -> None:
    table = ensure_table(spark, ns, name)
    out = df.withColumn("events_snapshot_id", F.lit(lineage["events"]).cast("bigint")) \
            .withColumn("order_lines_snapshot_id", F.lit(lineage["order_lines"]).cast("bigint")) \
            .withColumn("loaded_run_id", F.lit(lineage["run_id"]))
    sync_column_comments(spark, ns, name)
    table_cols = spark.table(table).columns
    if sorted(out.columns) != sorted(table_cols):
        raise PromoPerformanceError(f"{table} columns differ from the job's: only in the table "
                                    f"{sorted(set(table_cols) - set(out.columns))}, only in the job "
                                    f"{sorted(set(out.columns) - set(table_cols))}; migrate the table first")
    replace_all(out.select(*table_cols), table)


def compute(spark: SparkSession, ns: str) -> dict:
    """Compute and check both tables without writing (the dry run uses this alone)."""
    src = _read(spark, ns)
    require_known_products(src["events"], src["lines"], src["products"])
    daily = {r.d: r.n for r in src["events"].groupBy(F.to_date("event_ts").alias("d")).count()
             .withColumnRenamed("count", "n").collect()}
    promos = [Promo(r.promo_code, r.starts_at, r.ends_at) for r in src["promotions"].collect()]
    rows = choose_windows(promos, daily, date.fromisoformat(config.HISTORY_START))
    windows = spark.createDataFrame(rows, WINDOW_ROW_SCHEMA)
    measured = _freeze(spark, window_measures(src["events"], src["lines"], src["products"],
                                              src["promotions"], windows))
    perf = _freeze(spark, summarise(src["promotions"], measured, coded_measures(src["lines"], src["promotions"])))
    perf_rows = perf.collect()
    coded_independent = (src["lines"].where(F.col("status").isin(*COUNTED))
                         .join(src["promotions"].select("promo_code"), "promo_code", "left_semi").count())
    _check(perf_rows, rows, len(promos), sum(r.coded_lines for r in perf_rows), coded_independent)
    return {"windows": windows.join(measured, ["promo_code", "weeks_before"], "left"), "perf": perf,
            "summary": _summary(rows, perf_rows, src["snapshots"]), "snapshots": src["snapshots"]}


def build(spark: SparkSession, ns: str, run_id: str) -> dict:
    """Compute and check both tables, then write them. Returns counts for the log."""
    result = compute(spark, ns)
    lineage = {**result["snapshots"], "run_id": run_id}
    _write(spark, ns, result["windows"], "promo_windows", lineage)
    _write(spark, ns, result["perf"], "promo_performance", lineage)
    return result["summary"]


def _summary(rows: list[dict], perf_rows: list, snapshots: dict) -> dict:
    skips: dict[str, int] = {}
    for r in rows:
        if r["skip_reason"]:
            skips[r["skip_reason"]] = skips.get(r["skip_reason"], 0) + 1
    under = {r.promo_code: r.baseline_windows for r in perf_rows if r.baseline_windows < WINDOWS_USED}
    return {"promotions": len(perf_rows), "comparison_windows_used": sum(r.baseline_windows for r in perf_rows),
            "skips": skips, "under_4_windows": under,
            "coded_lines": sum(r.coded_lines for r in perf_rows),
            "coded_lines_outside_window": sum(r.coded_lines_outside_window for r in perf_rows),
            "snapshots": snapshots}
