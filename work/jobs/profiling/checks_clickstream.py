"""Clickstream checks, run once per platform, plus the cross-platform overlap.

`ts` below is event_ts as a wall-clock TIMESTAMP_NTZ: as stored for the old
platform (no zone), and the UTC wall clock for the new one (session zone UTC).
Comparing the two is how the time-zone question (H1) is settled.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from helpers import daily_gaps, in_history, null_profile, patterns, rows, vocab

BUSINESS_COLS = ["event_id", "session_id", "customer_id", "product_id", "event_type",
                 "event_ts", "device", "city", "referrer", "order_id"]


def with_ts(df: DataFrame) -> DataFrame:
    return df.withColumn("ts", F.col("event_ts").cast("timestamp_ntz"))


def price_pesewas(df: DataFrame, platform: str):
    if platform == "old":
        return F.round(F.col("price_ghs") * 100).cast("long")
    return F.col("price_pesewas")


def profile_platform(df: DataFrame, platform: str, products: DataFrame,
                     order_ids: DataFrame) -> dict:
    df = with_ts(df)
    price_col = "price_ghs" if platform == "old" else "price_pesewas"
    cols = BUSINESS_COLS + [price_col] + (["app_version"] if platform == "new" else [])
    out = {"rows": df.count()}
    out["nulls"] = null_profile(df, cols)
    out["ts_range"] = rows(df.agg(F.min("ts").alias("min"), F.max("ts").alias("max")), 1)[0]
    out["outside_history"] = rows(
        df.where(~in_history(F.col("ts")))
          .groupBy(F.date_format("ts", "yyyy-MM").alias("month")).count().orderBy("month"))
    out["vocab"] = {c: vocab(df, c) for c in ("event_type", "device", "city", "referrer")}
    out["id_patterns"] = {c: patterns(df, c) for c in ("event_id", "session_id", "order_id")}
    out["folder_lag"] = folder_lag(df, platform)
    out["duplicates"] = duplicates(df)
    out["price"] = price_checks(df, platform, products)
    out["product_not_in_catalogue"] = rows(
        df.join(products.select("product_id"), "product_id", "left_anti")
          .agg(F.count("*").alias("rows"), F.countDistinct("product_id").alias("ids")), 1)[0]
    out["purchases"] = purchase_checks(df, order_ids)
    daily = rows(df.groupBy(F.to_date("ts").cast("string").alias("day"))
                   .agg(F.count("*").alias("n")).orderBy("day"), 1000)
    out["daily_gaps"] = daily_gaps(daily)
    out["hour_of_day"] = rows(df.groupBy(F.hour("ts").alias("hour")).count().orderBy("hour"), 24)
    return out


def folder_lag(df: DataFrame, platform: str) -> list[dict]:
    """Days between the event and the folder it was delivered in."""
    if platform == "old":
        folder = F.to_date(F.concat(
            F.regexp_extract("source_file", r"year=(\d{4})", 1), F.lit("-"),
            F.regexp_extract("source_file", r"month=(\d{2})", 1), F.lit("-01")))
        lag = F.months_between(F.trunc(F.to_date("ts"), "month"), folder).cast("int")
        name = "event_month_minus_folder_month"
    else:
        folder = F.to_date(F.regexp_extract("source_file", r"ingest_date=(\d{4}-\d{2}-\d{2})", 1))
        lag = F.datediff(folder, F.to_date("ts"))
        name = "folder_day_minus_event_day"
    return rows(df.groupBy(lag.alias(name)).count().orderBy(name), 60)


def duplicates(df: DataFrame) -> dict:
    total = df.count()
    distinct_ids = df.select("event_id").distinct().count()
    distinct_rows = df.select(*BUSINESS_COLS).distinct().count()
    return {"rows": total, "distinct_event_id": distinct_ids, "distinct_full_rows": distinct_rows,
            "extra_rows_same_event_id": total - distinct_ids,
            "extra_rows_identical": total - distinct_rows,
            "same_id_different_content": distinct_rows - distinct_ids}


def price_checks(df: DataFrame, platform: str, products: DataFrame) -> dict:
    p = price_pesewas(df, platform)
    raw = F.col("price_ghs" if platform == "old" else "price_pesewas")
    out = rows(df.agg(F.min(raw).alias("min"), F.max(raw).alias("max"),
                      F.sum(raw.isNull().cast("long")).alias("null"),
                      F.sum((raw <= 0).cast("long")).alias("zero_or_negative")), 1)[0]
    if platform == "old":
        off_cent = F.abs(F.col("price_ghs") * 100 - F.round(F.col("price_ghs") * 100)) > 1e-6
        out["more_than_2_decimals"] = df.where(off_cent).count()
    joined = df.select("product_id", p.alias("pesewas")).join(
        products.select("product_id", (F.col("list_price_ghs") * 100).cast("long").alias("list")),
        "product_id")
    ratio = F.round(F.try_divide(F.col("pesewas"), F.col("list")), 2)
    out["vs_list_price"] = rows(joined.groupBy(ratio.alias("price_over_list")).count()
                                .orderBy(F.desc("count")), 15)
    return out


def purchase_checks(df: DataFrame, order_ids: DataFrame) -> dict:
    with_order = df.where(F.col("order_id").isNotNull())
    return {
        "event_types_with_order_id": vocab(with_order, "event_type", 10),
        "order_id_not_in_orders": rows(
            with_order.join(order_ids, "order_id", "left_anti")
                      .agg(F.count("*").alias("rows"),
                           F.countDistinct("order_id").alias("order_ids")), 1)[0]}


def overlap(old: DataFrame, new: DataFrame) -> dict:
    """Old vs new during the switch: daily volumes and content matches with time offsets."""
    old, new = with_ts(old), with_ts(new)
    lo, hi = "2025-06-25", "2025-08-10"
    win = lambda d: d.where((F.col("ts") >= lo) & (F.col("ts") < hi))  # noqa: E731
    daily = (win(old).groupBy(F.to_date("ts").alias("day")).agg(F.count("*").alias("old"))
             .join(win(new).groupBy(F.to_date("ts").alias("day")).agg(F.count("*").alias("new")),
                   "day", "full").orderBy("day"))
    keys = ["customer_id", "product_id"]
    o = win(old).select(*keys, F.col("ts").alias("ts_old"), F.col("event_type").alias("type_old"))
    n = win(new).select(*keys, F.col("ts").alias("ts_new"), F.col("event_type").alias("type_new"))
    diff = (F.unix_timestamp("ts_new") - F.unix_timestamp("ts_old"))
    matches = o.join(n, keys).where(F.abs(diff) <= 6 * 3600)
    return {
        "daily": rows(daily, 60),
        "content_match_offset_seconds": rows(
            matches.groupBy(diff.alias("offset_s")).count().orderBy(F.desc("count")), 10),
        "matched_type_pairs": rows(
            matches.where(diff == 0).groupBy("type_old", "type_new").count()
                   .orderBy(F.desc("count")), 15)}
