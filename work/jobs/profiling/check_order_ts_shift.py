"""Lead 6 follow-up: exact extent of the +60 min order_ts shift, and its effect on promo windows.

Dev showed order_ts = purchase event + 60 min for some `app` orders only,
Mar 2025 to Apr 2026. This pins it down on any copy:
  * minutes:          distribution of (order_ts - purchase event) per channel;
                      a gap outside 0-1 or 60-61 min is bucketed "other", not hidden.
  * app_daily:        per purchase day, app orders at +0 and +60 (first and last
                      affected day, and any unaffected day inside the range).
  * shift_by_version: inside the affected range, by platform and app_version
                      (is one app build responsible?).
  * coverage:         orders with and without a matching purchase event (the
                      rule can only be checked on matched orders).
  * promo_windows:    orders inside a promotion window by purchase event time
                      versus by raw order_ts, per promo type and channel.
Windows are [start, end): start inclusive, end exclusive.

Edge cases: only `purchase` events carry an order_id (profile_history.json,
event_types_with_order_id), but the filter is explicit anyway; an order with
purchase events on both platforms keeps the platform of the earliest one;
orders with no purchase event are counted in `coverage`, not dropped silently;
overlapping promotion windows of one type, or a result larger than its row
limit, stop the job (either would make the counts wrong).

Ghana (Africa/Accra) is UTC+0 with no daylight saving, so UTC wall-clock
time equals local time for both platforms.

Run inside the spark container (read only on the data):
    spark-submit /home/jovyan/work/jobs/profiling/check_order_ts_shift.py --dataset dev
Writes work/reports/order_ts_shift_<dataset>.json.
"""

import argparse
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE.parent)]

import config  # noqa: E402
import readers  # noqa: E402
from checks_clickstream import with_ts  # noqa: E402
from checks_reference import parse_promotions  # noqa: E402
from common.logs import get_logger, step  # noqa: E402
from helpers import rows  # noqa: E402
from pyspark.sql import DataFrame  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

# History minutes are 0, 1, 60 or 61 only (evidence/phase1_review_checks.txt);
# the extra minute is second-level rounding. Anything else is "other".
NO_SHIFT_MIN = (0, 1)
SHIFT_60_MIN = (60, 61)
MAX_DAYS = 1000            # 730 days in the history; collect fails above this


def purchases(old: DataFrame, new: DataFrame) -> DataFrame:
    """One row per order_id with its purchase event time (earliest if duplicated)."""
    is_buy = F.col("event_type") == "purchase"   # same name on both platforms
    both = (with_ts(old).where(is_buy)
            .select("order_id", "ts", F.lit(None).cast("string").alias("app_version"))
            .withColumn("platform", F.lit("old"))
            .unionByName(with_ts(new).where(is_buy).select("order_id", "ts", "app_version")
                         .withColumn("platform", F.lit("new"))))
    return (both.where(F.col("order_id").isNotNull())
            .groupBy("order_id")
            .agg(F.min("ts").alias("event_ts"),
                 F.min_by("platform", "ts").alias("platform"),
                 F.min_by("app_version", "ts").alias("app_version")))


def order_heads(orders: DataFrame) -> DataFrame:
    """One row per order_id: the first line's order_ts and channel."""
    return (orders.where(F.col("line_no") == 1)
            .select("order_id", "order_ts", "channel")
            .dropDuplicates(["order_id"]))


def matched(orders: DataFrame, buys: DataFrame) -> DataFrame:
    minutes = F.round((F.unix_timestamp("order_ts") - F.unix_timestamp("event_ts")) / 60)
    return (order_heads(orders).join(buys, "order_id")
            .withColumn("minutes", minutes.cast("int"))
            .withColumn("shift", F.when(F.col("minutes").isin(*SHIFT_60_MIN), "plus_60")
                        .when(F.col("minutes").isin(*NO_SHIFT_MIN), "plus_0")
                        .otherwise("other"))
            .withColumn("day", F.to_date("event_ts")))


def collect_all(df: DataFrame, limit: int) -> list[dict]:
    """Collect a small result; fail loudly rather than truncate it."""
    out = rows(df, limit + 1)
    if len(out) > limit:
        raise RuntimeError(f"result has more than {limit} rows; raise the limit")
    return out


def overlapping_windows(p: DataFrame) -> int:
    """Pairs of same-type promotion windows that overlap (an order would count twice)."""
    a, b = p.alias("a"), p.alias("b")
    return (a.join(b, (F.col("a.promo_type") == F.col("b.promo_type"))
                   & (F.col("a.promo_code") < F.col("b.promo_code"))
                   & (F.col("a.start_ts") < F.col("b.end_ts"))
                   & (F.col("b.start_ts") < F.col("a.end_ts")))
            .count())


def affected_range(app_daily: list[dict]) -> dict:
    days = [r["day"] for r in app_daily if r["plus_60"] > 0]
    if not days:
        return {"first": None, "last": None, "unaffected_days_inside": []}
    first, last = min(days), max(days)
    inside = [r["day"] for r in app_daily
              if first <= r["day"] <= last and r["plus_60"] == 0]
    return {"first": first, "last": last, "unaffected_days_inside": inside}


def promo_windows(j: DataFrame, promos: DataFrame) -> list[dict]:
    p = promos.select("promo_code", "start_ts", "end_ts",
                      F.when(F.col("promo_name").startswith("Flash sale"), "flash")
                      .otherwise("other").alias("promo_type"))
    overlaps = overlapping_windows(p)
    if overlaps:
        raise RuntimeError(f"{overlaps} overlapping promotion window pair(s); counts would double")

    def inside(c: str):
        return (F.col(c) >= F.col("start_ts")) & (F.col(c) < F.col("end_ts"))

    hit = j.join(p, inside("event_ts") | inside("order_ts"))
    return collect_all(hit.groupBy("promo_type", "channel").agg(
        F.sum(inside("event_ts").cast("long")).alias("by_event_ts"),
        F.sum(inside("order_ts").cast("long")).alias("by_order_ts"),
        F.sum((inside("event_ts") & ~inside("order_ts")).cast("long")).alias("pushed_out"),
        F.sum((~inside("event_ts") & inside("order_ts")).cast("long")).alias("pulled_in"))
        .orderBy("promo_type", "channel"), 20)


def run(orders: DataFrame, old: DataFrame, new: DataFrame, promos: DataFrame) -> dict:
    j = matched(orders, purchases(old, new)).cache()
    app = j.where(F.col("channel") == "app")
    app_daily = collect_all(app.groupBy("day").agg(
        F.sum((F.col("shift") == "plus_0").cast("long")).alias("plus_0"),
        F.sum((F.col("shift") == "plus_60").cast("long")).alias("plus_60"))
        .orderBy("day"), MAX_DAYS)
    rng = affected_range(app_daily)
    in_rng = (F.col("day") >= F.lit(rng["first"])) & (F.col("day") <= F.lit(rng["last"])) \
        if rng["first"] else F.lit(False)
    heads = order_heads(orders)
    return {
        "minutes": collect_all(j.groupBy("channel", "minutes").count()
                        .orderBy("channel", F.desc("count")), 40),
        "affected_range": rng,
        "shift_by_version": collect_all(app.where(in_rng).groupBy("platform", "app_version", "shift")
                                 .count().orderBy("platform", "app_version", "shift"), 60),
        "coverage": collect_all(heads.join(j.select("order_id"), "order_id", "left_anti")
                                .groupBy("channel").count().withColumnRenamed("count", "unmatched")
                                .join(j.groupBy("channel").count()
                                      .withColumnRenamed("count", "matched"), "channel", "outer")
                                .fillna(0, ["unmatched", "matched"]), 10),
        "promo_windows": promo_windows(j, promos),
        "app_daily": app_daily,
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", required=True, choices=["dev", "history"])
    args = ap.parse_args()
    log = get_logger(f"order_ts_shift_{args.dataset}")
    spark = config.spark_session(f"phase1_order_ts_shift_{args.dataset}")
    spark.sparkContext.setLogLevel("WARN")
    root = config.dataset_dir(args.dataset)
    out = config.REPORT_DIR / f"order_ts_shift_{args.dataset}.json"
    try:
        with step(log, f"{args.dataset}:order_ts_shift") as info:
            result = run(readers.orders(spark, root), readers.clickstream(spark, root, "old"),
                         readers.clickstream(spark, root, "new"),
                         parse_promotions(readers.promotions(spark, root)))
            info["rows"] = sum(r["matched"] for r in result["coverage"])
            info["unmatched"] = sum(r["unmatched"] for r in result["coverage"])
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_text(json.dumps(result, indent=1, default=str), encoding="utf-8")
            info["wrote"] = out
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
