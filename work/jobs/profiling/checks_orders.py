"""Order-line checks: exports, keys and duplicates, values, promo codes, growth.

The candidate business key of an order line is (order_id, line_no). Duplicates
are split into identical re-exports (same business content) and same-key rows
whose content differs (updates or conflicts), with the columns that differ.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from helpers import daily_gaps, in_history, null_profile, patterns, rows, vocab

KEY = ["order_id", "line_no"]
BUSINESS_COLS = ["order_id", "line_no", "customer_id", "product_id", "quantity",
                 "unit_price_ghs", "discount_ghs", "promo_code", "order_ts",
                 "channel", "city", "status"]


def profile_orders(orders: DataFrame, products: DataFrame, promos: DataFrame) -> dict:
    out = {"rows": orders.count()}
    out["exports"] = rows(orders.groupBy("export_date", "schema_version").agg(
        F.count("*").alias("rows"), F.min("order_ts").alias("min_order_ts"),
        F.max("order_ts").alias("max_order_ts"), F.min("exported_at").alias("exported_at"))
        .orderBy("export_date"), 40)
    out["nulls"] = null_profile(orders, BUSINESS_COLS)
    out["outside_history"] = orders.where(~in_history(F.col("order_ts"))).count()
    out["vocab"] = {c: vocab(orders, c) for c in ("channel", "status", "city", "promo_code")}
    out["customer_id_patterns"] = {
        str(v): patterns(orders.where(F.col("schema_version") == v), "customer_id")
        for v in (1, 2)}
    out["order_id_patterns"] = patterns(orders, "order_id")
    out["duplicates"] = duplicates(orders)
    out["values"] = value_checks(orders)
    out["promo_codes"] = promo_checks(orders, promos)
    out["product_not_in_catalogue"] = orders.join(
        products.select("product_id"), "product_id", "left_anti").count()
    ratio = F.round(F.try_divide(F.col("unit_price_ghs"), F.col("list_price_ghs")), 2)
    out["unit_vs_list_price"] = rows(
        orders.join(products.select("product_id", "list_price_ghs"), "product_id")
              .groupBy(ratio.alias("unit_over_list")).count().orderBy(F.desc("count")), 15)
    daily = rows(orders.dropDuplicates(KEY)
                 .groupBy(F.to_date("order_ts").cast("string").alias("day"))
                 .agg(F.countDistinct("order_id").alias("n")).orderBy("day"), 1000)
    out["orders_per_day"] = {"first_30": daily[:30], "last_30": daily[-30:],
                             "gaps": daily_gaps(daily)}
    return out


def duplicates(orders: DataFrame) -> dict:
    total = orders.count()
    keys = orders.select(*KEY).distinct().count()
    contents = orders.select(*BUSINESS_COLS).distinct().count()
    dup_keys = orders.groupBy(*KEY).agg(
        F.count("*").alias("n"),
        F.array_sort(F.collect_set("export_date")).alias("exports"),
        *[F.countDistinct(F.coalesce(F.col(c).cast("string"), F.lit("<null>"))).alias(c)
          for c in BUSINESS_COLS if c not in KEY]).where("n > 1")
    differing = {c: dup_keys.where(F.col(c) > 1).count()
                 for c in BUSINESS_COLS if c not in KEY}
    return {"rows": total, "distinct_keys": keys, "distinct_contents": contents,
            "extra_rows_identical": total - contents,
            "keys_with_differing_content": contents - keys,
            "duplicated_keys": dup_keys.count(),
            "export_combinations": rows(dup_keys.groupBy("exports").count()
                                        .orderBy(F.desc("count")), 20),
            "columns_that_differ": differing}


def value_checks(orders: DataFrame) -> dict:
    line_value = F.col("unit_price_ghs") * F.col("quantity")
    flags = {
        "quantity_le_0": F.col("quantity") <= 0,
        "unit_price_le_0": F.col("unit_price_ghs") <= 0,
        "discount_lt_0": F.col("discount_ghs") < 0,
        "discount_gt_line_value": F.col("discount_ghs") > line_value,
        "discount_without_promo": (F.col("discount_ghs") > 0) & F.col("promo_code").isNull(),
        "promo_without_discount": (F.col("discount_ghs") == 0) & F.col("promo_code").isNotNull(),
    }
    counts = rows(orders.agg(*[F.sum(c.cast("long")).alias(k) for k, c in flags.items()]), 1)[0]
    counts["promo_without_discount_by_channel"] = rows(
        orders.where(flags["promo_without_discount"]).groupBy("channel").count())
    counts["promo_lines_by_channel"] = rows(
        orders.where(F.col("promo_code").isNotNull()).groupBy("channel").agg(
            F.count("*").alias("lines"),
            F.sum((F.col("discount_ghs") == 0).cast("long")).alias("zero_discount")))
    return counts


def promo_checks(orders: DataFrame, promos: DataFrame) -> dict:
    """Promo codes on lines: unknown codes, and lines ordered outside the code's window."""
    p = promos.select("promo_code", "start_ts", "end_ts")
    coded = orders.where(F.col("promo_code").isNotNull())
    unknown = coded.join(p, "promo_code", "left_anti")
    known = coded.join(p, "promo_code")
    outside = known.where((F.col("order_ts") < F.col("start_ts")) |
                          (F.col("order_ts") >= F.col("end_ts")))
    minutes = F.round((F.unix_timestamp("order_ts") - F.unix_timestamp("start_ts")) / 60)
    return {"lines_with_code": coded.count(),
            "unknown_code_lines": unknown.count(),
            "unknown_codes": vocab(unknown, "promo_code", 20),
            "outside_window_lines": outside.count(),
            "outside_window_minutes_from_start": rows(
                outside.groupBy(minutes.alias("minutes_from_start")).count()
                       .orderBy(F.desc("count")), 15)}
