"""The improvement beyond the brief: does a promotion's gain survive outside its window? (PHASES.md 7.i1)

The lift (promo_performance) compares the promotion's 2-hour window with ordinary windows. It cannot
see Finance's strongest objection: shoppers who wait for the sale, or who buy less in the days
after it, so the gain in the window is moved from other days rather than added. This step widens
the view to a 5-day span around the window's calendar day D:
    day_before   D-1
    sale_day     D (the whole day, so it includes the window)
    3_days_after D+1 .. D+3
and compares each period, and the 5 days together, with the same span around each comparison
window the lift used (promo_windows.used), by order_ts day.

Measures: net revenue, discount and gross sales (quantity * unit_price_ghs) of the promotion's
category (every category for ALL), delivered and pending lines (ADR-001).
Comparison value: median over the clean comparison spans (as ADR-002 uses the median).
A comparison span is dropped when any of its days is outside the history, or holds another
promotion of the same category or ALL (for an ALL promotion: any promotion).
span_status of the promotion's own span, first that applies:
    OUTSIDE_HISTORY        a day of its span is outside the history (own values cover the days inside)
    OTHER_PROMOTION_NEAR   another promotion of the same category or ALL starts on a day of its span
    NO_COMPARISON          no clean comparison span
    OK                     lifts, kept share and break-even margin are filled only for OK
Derived (OK only):
    kept_pct               lift over 5 days as a percent of the window lift (promo_performance)
    break_even_margin_pct  extra discount / extra gross sales over 5 days, in percent: the gross
                           margin on these goods above which the promotion added profit, if the
                           cost of goods is a fixed share of list price (ASSUMPTIONS.md).
Edge cases: a day with no sales counts 0, not NULL; medians of an even count are the mean of the
middle two; a promotion with no used windows gets no row (every promotion has its own window).
Built-in functions only; the inputs are a daily total per category (a few thousand rows).
"""

from datetime import date

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from common.lake import current_snapshot, ensure_table, replace_all, sync_column_comments
from steps.promo_performance import COUNTED, MONEY, PCT

DAYS_BEFORE, DAYS_AFTER = 1, 3
# period -> (first offset, last offset) from the sale day, inclusive
PERIODS = {"day_before": (-DAYS_BEFORE, -1), "sale_day": (0, 0), "3_days_after": (1, DAYS_AFTER),
           "5_days": (-DAYS_BEFORE, DAYS_AFTER)}
TOTALS = ("discount", "gross")                       # over the 5 days only
LINEAGE_COLUMNS = ("order_lines_snapshot_id", "promo_windows_snapshot_id", "loaded_run_id")


class PromoNetEffectError(RuntimeError):
    """A consistency check failed before writing. Nothing has been written."""


def daily_sales(lines: DataFrame, products: DataFrame) -> DataFrame:
    """(category, day, net, discount, gross) for every category, plus category ALL (every category)."""
    cats = F.broadcast(products.select("product_id", "category"))
    gross = F.col("quantity") * F.col("unit_price_ghs")
    per_cat = (lines.where(F.col("status").isin(*COUNTED)).join(cats, "product_id")
               .groupBy("category", F.to_date("order_ts").alias("day"))
               .agg(F.sum(gross - F.col("discount_ghs")).alias("net"),
                    F.sum("discount_ghs").alias("discount"), F.sum(gross).alias("gross")))
    every = (per_cat.groupBy("day").agg(*[F.sum(c).alias(c) for c in ("net", "discount", "gross")])
             .withColumn("category", F.lit("ALL")))
    return per_cat.unionByName(every)


def span_days(windows: DataFrame, promotions: DataFrame) -> DataFrame:
    """One row per (promo_code, weeks_before, offset): the days of each used window's 5-day span."""
    used = (windows.where("used").select("promo_code", "weeks_before", F.to_date("window_start").alias("sale_day"))
            .join(promotions.select("promo_code", "category"), "promo_code"))
    offsets = F.explode(F.sequence(F.lit(-DAYS_BEFORE), F.lit(DAYS_AFTER))).alias("offset")
    return used.select("*", offsets).withColumn("day", F.date_add("sale_day", F.col("offset")))


def _near_other(days: DataFrame, promotions: DataFrame) -> DataFrame:
    """(promo_code, weeks_before) whose span holds another promotion of the same category or ALL."""
    starts = promotions.select(F.col("promo_code").alias("other"), F.col("category").alias("other_category"),
                               F.to_date("starts_at").alias("day"))
    same = ((F.col("other_category") == F.col("category")) | (F.col("other_category") == "ALL")
            | (F.col("category") == "ALL"))
    return (days.join(F.broadcast(starts), "day").where((F.col("other") != F.col("promo_code")) & same)
            .select("promo_code", "weeks_before").distinct().withColumn("near_other", F.lit(True)))


def span_measures(days: DataFrame, daily: DataFrame, promotions: DataFrame, start: date, end: date) -> DataFrame:
    """Per (promo_code, weeks_before): the period sums, and whether the span is outside or near another promotion."""
    filled = (days.join(daily, ["category", "day"], "left")
              .select("*", *[F.coalesce(F.col(c), F.lit(0)).alias(f"_{c}") for c in ("net", "discount", "gross")]))
    outside = (F.col("day") < F.lit(start)) | (F.col("day") >= F.lit(end))
    sums = [F.sum(F.when(F.col("offset").between(lo, hi), F.col("_net")).otherwise(0)).alias(f"net_{p}")
            for p, (lo, hi) in PERIODS.items()]
    sums += [F.sum(f"_{c}").alias(f"{c}_5_days") for c in TOTALS]
    per_span = (filled.groupBy("promo_code", "weeks_before", "category", "sale_day")
                .agg(*sums, F.max(outside.cast("int")).alias("_outside")))
    return (per_span.join(_near_other(days, promotions), ["promo_code", "weeks_before"], "left")
            .withColumn("near_other", F.coalesce("near_other", F.lit(False)))
            .withColumn("outside", F.col("_outside") == 1).drop("_outside"))


def _money(c: Column) -> Column:
    return c.cast(MONEY)


def net_effect(windows: DataFrame, promotions: DataFrame, lines: DataFrame, products: DataFrame,
               perf: DataFrame, start: date, end: date) -> DataFrame:
    """One row per promotion with a used window: own span, comparison medians, lifts, kept share, break-even."""
    spans = span_measures(span_days(windows, promotions), daily_sales(lines, products), promotions, start, end)
    measures = [f"net_{p}" for p in PERIODS] + [f"{c}_5_days" for c in TOTALS]
    own = spans.where("weeks_before = 0").drop("weeks_before")
    base = (spans.where("weeks_before > 0 AND NOT outside AND NOT near_other").groupBy("promo_code")
            .agg(F.count(F.lit(1)).alias("comparison_spans"),
                 *[_money(F.round(F.median(m), 2)).alias(f"base_{m}") for m in measures]))
    j = (own.join(base, "promo_code", "left")
         .join(perf.select("promo_code", F.col("lift_net_revenue_ghs").alias("window_lift_ghs")), "promo_code", "left")
         .withColumn("comparison_spans", F.coalesce("comparison_spans", F.lit(0))))
    status = (F.when(F.col("outside"), "OUTSIDE_HISTORY").when(F.col("near_other"), "OTHER_PROMOTION_NEAR")
              .when(F.col("comparison_spans") == 0, "NO_COMPARISON").otherwise("OK"))
    j = j.withColumn("span_status", status)
    ok = F.col("span_status") == "OK"

    def lift(m: str) -> Column:
        return F.when(ok, _money(F.col(m) - F.col(f"base_{m}")))

    def pct(num: Column, den: Column) -> Column:
        return F.when(ok & (den > 0), F.round(F.lit(100) * num / den, 1)).cast(PCT)

    per_period = []
    for p in PERIODS:
        per_period += [_money(F.col(f"net_{p}")).alias(f"net_{p}_ghs"),
                       F.col(f"base_net_{p}").alias(f"base_net_{p}_ghs"), lift(f"net_{p}").alias(f"lift_{p}_ghs")]
    extra_discount = F.col("discount_5_days") - F.col("base_discount_5_days")
    extra_gross = F.col("gross_5_days") - F.col("base_gross_5_days")
    kept = F.when(ok & (F.col("window_lift_ghs") != 0),
                  F.round(F.lit(100) * (F.col("net_5_days") - F.col("base_net_5_days")) / F.col("window_lift_ghs"), 1)
                  ).cast(PCT)
    return j.select("promo_code", "category", "sale_day", "span_status", F.col("comparison_spans").cast("int"),
                    *per_period, _money(F.col("window_lift_ghs")).alias("window_lift_ghs"), kept.alias("kept_pct"),
                    _money(F.col("discount_5_days")).alias("discount_5_days_ghs"),
                    F.col("base_discount_5_days").alias("base_discount_5_days_ghs"),
                    _money(F.col("gross_5_days")).alias("gross_5_days_ghs"),
                    F.col("base_gross_5_days").alias("base_gross_5_days_ghs"),
                    pct(extra_discount, extra_gross).alias("break_even_margin_pct"))


def _check(rows: list, perf: dict, promotions: int) -> None:
    """One row per promotion; the sale day (whole day) holds at least the window's net revenue."""
    problems = []
    if len(rows) != promotions or len({r.promo_code for r in rows}) != promotions:
        problems.append(f"{len(rows)} rows for {promotions} promotions")
    short = [r.promo_code for r in rows if perf.get(r.promo_code) is not None and r.net_sale_day_ghs < perf[r.promo_code]]
    if short:
        problems.append(f"sale day below its own window's net revenue: {short}")
    if problems:
        raise PromoNetEffectError("; ".join(problems))


def compute(spark: SparkSession, ns: str, start: date, end: date) -> dict:
    """Compute and check from promo_windows (current) and the order_lines snapshot it used; writes nothing."""
    win_snap = current_snapshot(spark, f"{ns}.promo_windows")
    if win_snap is None:
        raise PromoNetEffectError(f"{ns}.promo_windows never written; build the promotion lift first")
    windows = spark.sql(f"SELECT * FROM {ns}.promo_windows VERSION AS OF {win_snap}")
    lines_snap = windows.select(F.max("order_lines_snapshot_id")).first()[0]
    lines = spark.sql(f"SELECT * FROM {ns}.order_lines VERSION AS OF {lines_snap}")
    perf = spark.table(f"{ns}.promo_performance")
    promotions = spark.table(f"{ns}.promotions")
    out = net_effect(windows, promotions, lines, spark.table(f"{ns}.products"), perf, start, end)
    rows = out.collect()
    _check(rows, {r.promo_code: r.net_revenue_ghs for r in perf.collect()}, promotions.count())
    statuses: dict[str, int] = {}
    for r in rows:
        statuses[r.span_status] = statuses.get(r.span_status, 0) + 1
    return {"rows": rows, "schema": out.schema, "summary": {
        "promotions": len(rows), "statuses": statuses, "order_lines_snapshot": lines_snap,
        "promo_windows_snapshot": win_snap}}


def build(spark: SparkSession, ns: str, run_id: str, start: date, end: date) -> dict:
    """Compute and check, then replace the table whole in one commit (rerun-safe). Returns the summary."""
    result = compute(spark, ns, start, end)
    s = result["summary"]
    table = ensure_table(spark, ns, "promo_net_effect")
    sync_column_comments(spark, ns, "promo_net_effect")
    frozen = (spark.createDataFrame(result["rows"], result["schema"])
              .withColumn("order_lines_snapshot_id", F.lit(s["order_lines_snapshot"]).cast("bigint"))
              .withColumn("promo_windows_snapshot_id", F.lit(s["promo_windows_snapshot"]).cast("bigint"))
              .withColumn("loaded_run_id", F.lit(run_id)))
    replace_all(frozen.select(*spark.table(table).columns), table)
    return s
