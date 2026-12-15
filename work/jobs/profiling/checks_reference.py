"""Promotions, products and Finance's corrections, plus promo windows vs traffic."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from helpers import in_history, null_profile, rows, vocab

TS_FORMAT = "yyyy-MM-dd HH:mm"
VIEW_TYPES = ("page_view", "view")     # both platforms' names, from the vocab check


def parse_promotions(raw: DataFrame) -> DataFrame:
    """Typed promotions; unparseable values become NULL and are counted by the checks."""
    ts = lambda c: F.try_to_timestamp(F.col(c), F.lit(TS_FORMAT)).cast("timestamp_ntz")  # noqa: E731
    return (raw.withColumn("start_ts", ts("starts_at_local"))
               .withColumn("end_ts", ts("ends_at_local"))
               .withColumn("discount_pct_int", F.col("discount_pct").try_cast("int"))
               .withColumn("hero_product_int", F.col("hero_product_id").try_cast("int")))


def profile_promotions(promos: DataFrame, products: DataFrame) -> dict:
    minutes = (F.unix_timestamp("end_ts") - F.unix_timestamp("start_ts")) / 60
    a, b = promos.alias("a"), promos.alias("b")
    overlaps = a.join(b, (F.col("a.promo_code") < F.col("b.promo_code")) &
                      (F.col("a.start_ts") < F.col("b.end_ts")) &
                      (F.col("b.start_ts") < F.col("a.end_ts")))
    return {
        "rows": promos.count(),
        "distinct_codes": promos.select("promo_code").distinct().count(),
        "unparseable": rows(promos.agg(
            F.sum(F.col("start_ts").isNull().cast("long")).alias("start"),
            F.sum(F.col("end_ts").isNull().cast("long")).alias("end"),
            F.sum(F.col("discount_pct_int").isNull().cast("long")).alias("discount_pct"),
            F.sum(F.col("hero_product_int").isNull().cast("long")).alias("hero_product")), 1)[0],
        "duration_minutes": vocab(promos.withColumn("minutes", minutes), "minutes", 10),
        "start_hour_weekday": vocab(promos.withColumn(
            "start", F.concat_ws(" ", F.date_format("start_ts", "E"),
                                 F.date_format("start_ts", "HH:mm"))), "start", 20),
        "discount_pct": vocab(promos, "discount_pct_int", 20),
        "category": vocab(promos, "category", 20),
        "outside_history": promos.where(~in_history(F.col("start_ts"))).count(),
        "overlapping_pairs": rows(overlaps.select("a.promo_code", "b.promo_code",
                                                  "a.start_ts", "b.start_ts"), 20),
        "hero_not_in_catalogue": rows(promos.join(
            products.select(F.col("product_id").alias("hero_product_int")),
            "hero_product_int", "left_anti").select("promo_code", "hero_product_id"), 20),
        "category_not_in_catalogue": rows(promos.join(
            products.select("category").distinct(), "category", "left_anti")
            .select("promo_code", "category"), 20),
        "non_flash": rows(promos.where(~F.col("promo_name").startswith("Flash sale"))
                          .select("promo_code", "promo_name", "starts_at_local",
                                  "ends_at_local", "discount_pct"), 20),
    }


def profile_products(products: DataFrame) -> dict:
    return {"rows": products.count(),
            "distinct_ids": products.select("product_id").distinct().count(),
            "nulls": null_profile(products, [c for c in products.columns if c != "source_file"]),
            "category": vocab(products, "category", 20),
            "price": rows(products.agg(F.min("list_price_ghs").alias("min"),
                                       F.max("list_price_ghs").alias("max")), 1)[0]}


def profile_corrections(raw: DataFrame, orders: DataFrame) -> dict:
    c = (raw.withColumn("line_no_int", F.col("line_no").try_cast("int"))
            .withColumn("discount", F.col("correct_discount_ghs").try_cast("decimal(12,2)"))
            .withColumn("raised", F.try_to_date(F.col("raised_on"))))
    key = ["order_id", "line_no"]
    lines = orders.groupBy(*key).agg(
        F.count("*").alias("copies"), F.min("discount_ghs").alias("current_min"),
        F.max("discount_ghs").alias("current_max"),
        F.max(F.col("unit_price_ghs") * F.col("quantity")).alias("line_value"),
        F.first("channel").alias("channel"))
    j = c.withColumn("line_no", F.col("line_no_int")).join(lines, key, "left")
    per_key = c.groupBy("order_id", "line_no").agg(
        F.count("*").alias("n"), F.countDistinct("correct_discount_ghs").alias("values"))
    delta = F.col("discount") - F.col("current_max")
    return {
        "rows": c.count(),
        "unparseable": rows(c.agg(
            F.sum(F.col("line_no_int").isNull().cast("long")).alias("line_no"),
            F.sum(F.col("discount").isNull().cast("long")).alias("correct_discount"),
            F.sum(F.col("raised").isNull().cast("long")).alias("raised_on")), 1)[0],
        "reason": vocab(c, "reason", 20),
        "raised_on": vocab(c, "raised_on", 20),
        "keys_corrected_more_than_once": rows(per_key.where("n > 1").groupBy("n", "values")
                                              .count().orderBy("n"), 10),
        "no_matching_line": j.where(F.col("copies").isNull()).count(),
        "hit_duplicated_line": j.where(F.col("copies") > 1).count(),
        "correct_gt_line_value": j.where(F.col("discount") > F.col("line_value")).count(),
        "matched_by_channel": vocab(j.where(F.col("copies").isNotNull()), "channel", 10),
        "current_discount_on_matched": vocab(j.where(F.col("copies").isNotNull()),
                                             "current_max", 10),
        "delta_ghs": rows(j.agg(F.min(delta).alias("min"), F.max(delta).alias("max"),
                                F.sum(delta).alias("sum")), 1)[0],
    }


def promo_vs_traffic(events: DataFrame, promos: DataFrame) -> list[dict]:
    """Views per hour from 6 h before to 6 h after each window, per platform.

    events: columns ts (TIMESTAMP_NTZ wall clock), event_type, platform.
    The hour offset with the most views shows whether windows line up with traffic.
    """
    p = F.broadcast(promos.select("promo_code", "start_ts", "end_ts"))
    views = events.where(F.col("event_type").isin(*VIEW_TYPES))
    near = views.join(p, (F.col("ts") >= F.col("start_ts") - F.expr("INTERVAL 6 HOURS")) &
                      (F.col("ts") < F.col("end_ts") + F.expr("INTERVAL 6 HOURS")))
    offset = F.floor((F.unix_timestamp("ts") - F.unix_timestamp("start_ts")) / 3600)
    return rows(near.groupBy("promo_code", "platform", offset.alias("hour_offset")).count()
                .orderBy("promo_code", "platform", "hour_offset"), 5000)
