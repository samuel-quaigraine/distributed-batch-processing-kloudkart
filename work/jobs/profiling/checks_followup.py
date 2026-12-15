"""Follow-up checks for leads raised by the first profiling pass (dev copy).

E: is orders.order_ts in another zone? Compare each purchase event (clickstream,
   timestamp known) with its order's order_ts, matched on order_id.
B: where do the new platform's duplicate events come from (micro-batch files?).
F: what the unmatched corrections point at.
Plus: old-platform customer_id NULLs by event type, customer_id formats per
order schema version, promo-coded lines by minutes from window start, and the
contents of the year=2024/month=09 folder.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from checks_clickstream import with_ts
from helpers import rows, vocab


def order_ts_offset(old: DataFrame, new: DataFrame, orders: DataFrame) -> dict:
    purchases = (with_ts(old).select("order_id", "ts").withColumn("platform", F.lit("old"))
                 .unionByName(with_ts(new).select("order_id", "ts")
                              .withColumn("platform", F.lit("new")))
                 .where(F.col("order_id").isNotNull()))
    first_line = orders.where(F.col("line_no") == 1).select(
        "order_id", "order_ts", "schema_version", "channel").dropDuplicates(["order_id"])
    minutes = F.round((F.unix_timestamp("order_ts") - F.unix_timestamp("ts")) / 60)
    shifted = F.when(minutes >= 30, "plus_60").otherwise("plus_0")
    j = purchases.join(first_line, "order_id").withColumn("shift", shifted)
    return {"minutes": rows(j.groupBy("platform", "schema_version", minutes.alias("minutes"))
                            .count().orderBy(F.desc("count")), 20),
            "shift_by_channel": rows(j.groupBy("channel", "shift").count()
                                     .orderBy("channel", "shift"), 20),
            "shift_by_month": rows(j.groupBy(F.date_format("ts", "yyyy-MM").alias("month"),
                                             "shift").count().orderBy("month", "shift"), 60),
            "shift_by_utc_hour": rows(j.groupBy(F.hour("ts").alias("hour"), "shift").count()
                                      .orderBy("hour", "shift"), 48)}


def new_platform_duplicates(new: DataFrame) -> dict:
    kind = F.when(F.col("source_file").contains("/mb-"), "micro-batch").otherwise("daily")
    df = new.withColumn("file_kind", kind)
    dup_ids = df.groupBy("event_id").count().where("count > 1").select("event_id")
    dups = df.join(dup_ids, "event_id")
    same_file = dups.groupBy("event_id").agg(F.countDistinct("source_file").alias("files"))
    return {"rows_by_file_kind": vocab(df, "file_kind"),
            "dup_rows_by_file_kind": vocab(dups, "file_kind"),
            "dup_rows_by_month": rows(dups.groupBy(F.date_format("event_ts", "yyyy-MM")
                                                   .alias("month")).count().orderBy("month"), 30),
            "copies_spread_over_n_files": vocab(same_file, "files")}


def unmatched_corrections(corr: DataFrame, orders: DataFrame) -> dict:
    c = corr.withColumn("line_no", F.col("line_no").try_cast("int"))
    lines = orders.select("order_id", "line_no").distinct()
    miss = c.join(lines, ["order_id", "line_no"], "left_anti")
    order_known = miss.join(orders.select("order_id").distinct(), "order_id", "left_semi")
    return {"unmatched": miss.count(), "order_exists_line_missing": order_known.count(),
            "unmatched_by_reason": vocab(miss, "reason"),
            "examples": rows(miss.select("order_id", "line_no", "correct_discount_ghs", "reason"), 10),
            "max_line_no_of_those_orders": rows(orders.join(miss.select("order_id"), "order_id")
                                                .groupBy("order_id").agg(F.max("line_no")
                                                .alias("max_line_no")), 10)}


def promo_line_timing(orders: DataFrame, promos: DataFrame) -> list[dict]:
    p = promos.where(F.col("promo_name").startswith("Flash sale")).select(
        "promo_code", "start_ts")
    bucket = F.floor((F.unix_timestamp("order_ts") - F.unix_timestamp("start_ts")) / 900) * 15
    return rows(orders.join(p, "promo_code").groupBy(bucket.alias("minutes_from_start"))
                .count().orderBy("minutes_from_start"), 60)


def misc(old: DataFrame, orders: DataFrame) -> dict:
    sept = old.where(F.col("source_file").contains("year=2024/month=09"))
    return {"old_customer_null_by_type": rows(
                old.groupBy("event_type").agg(
                    F.count("*").alias("rows"),
                    F.sum(F.col("customer_id").isNull().cast("long")).alias("null_customer"))),
            "customer_id_examples": {str(v): rows(orders.where(F.col("schema_version") == v)
                                                  .select("customer_id").distinct(), 5)
                                     for v in (1, 2)},
            "sept_2024_folder": rows(with_ts(sept).agg(
                F.count("*").alias("rows"), F.min("ts").alias("min_ts"),
                F.max("ts").alias("max_ts")), 1)[0],
            "zero_price_lines_by_code": vocab(orders.where(F.col("unit_price_ghs") == 0),
                                              "promo_code", 10),
            "promo_no_discount_excl_freegift": rows(
                orders.where((F.col("discount_ghs") == 0) & F.col("promo_code").isNotNull()
                             & (F.col("promo_code") != "FREEGIFT"))
                      .groupBy("channel", "schema_version").count(), 10)}


def run(old, new, orders, promos, corr) -> dict:
    return {"order_ts_minus_purchase_event": order_ts_offset(old, new, orders),
            "new_platform_duplicates": new_platform_duplicates(new),
            "unmatched_corrections": unmatched_corrections(corr, orders),
            "promo_line_minutes_from_start": promo_line_timing(orders, promos),
            "misc": misc(old, orders)}
