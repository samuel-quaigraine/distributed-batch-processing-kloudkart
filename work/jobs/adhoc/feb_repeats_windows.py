"""Read-only: share of the February 2026 repeats (F-05, DUPLICATE_EVENT) inside the February flash windows.

Usage: spark-submit feb_repeats_windows.py <dev|history>
Repeats come from lake.<ns>.rejects (event_ts parsed from the stored raw payload); kept events
from lake.<ns>.events. A window is [starts_at, ends_at) from lake.<ns>.promotions, by time only
(any category). Raw events in a window = kept + repeats there.
"""
import sys
sys.path.insert(0, "/home/jovyan/work/jobs")
import config
from pyspark.sql import functions as F

FEB_START, MAR_START = "2026-02-01", "2026-03-01"

ns = config.namespace(sys.argv[1])
spark = config.spark_session("feb_repeats_windows")
feb = (F.col("ts") >= F.lit(FEB_START).cast("timestamp")) & (F.col("ts") < F.lit(MAR_START).cast("timestamp"))

windows = (spark.table(f"{ns}.promotions")
           .where((F.col("starts_at") < F.lit(MAR_START).cast("timestamp"))
                  & (F.col("ends_at") > F.lit(FEB_START).cast("timestamp")))
           .select("promo_code", "category", "starts_at", "ends_at", "window_minutes"))
print("WINDOWS", [tuple(map(str, r)) for r in windows.orderBy("starts_at").collect()])

repeats = (spark.table(f"{ns}.rejects")
           .where((F.col("source") == "events_new") & (F.col("reason_code") == "DUPLICATE_EVENT"))
           .select(F.get_json_object("payload", "$.event_ts").cast("timestamp").alias("ts"),
                   F.get_json_object("payload", "$.event_type").alias("event_type"))
           .withColumn("kind", F.lit("repeat")))
kept = (spark.table(f"{ns}.events").where(F.col("platform") == "new")
        .select(F.col("event_ts").alias("ts"), "event_type_raw").withColumnRenamed("event_type_raw", "event_type")
        .where(feb).withColumn("kind", F.lit("kept")))
both = repeats.unionByName(kept).cache()

checks = repeats.agg(F.count("*").alias("n"), F.sum(F.col("ts").isNull().cast("int")).alias("null_ts"),
                     F.sum((~feb).cast("int")).alias("outside_feb")).first()
print("REPEATS total", checks.n, "null_ts", checks.null_ts, "outside_feb", checks.outside_feb)

in_win = both.join(F.broadcast(windows), (F.col("ts") >= F.col("starts_at")) & (F.col("ts") < F.col("ends_at")))
per_promo = (in_win.groupBy("promo_code", "category", "starts_at")
             .pivot("kind", ["kept", "repeat"]).count().na.fill(0).orderBy("starts_at").collect())
for r in per_promo:
    raw = r.kept + r.repeat
    print("WINDOW", r.promo_code, r.category, r.starts_at, "kept", r.kept, "repeat", r.repeat,
          "raw", raw, "repeat_share_of_raw_pct", round(100 * r.repeat / raw, 3) if raw else None)

tot_rep = sum(r.repeat for r in per_promo)
tot_kept = sum(r.kept for r in per_promo)
feb_kept = kept.count()
print("INSIDE_WINDOWS repeats", tot_rep, "of", checks.n, "share_pct", round(100 * tot_rep / checks.n, 3))
print("INSIDE_WINDOWS kept", tot_kept, "of", feb_kept, "share_pct", round(100 * tot_kept / feb_kept, 3))
print("FEB repeat_share_of_raw_pct", round(100 * checks.n / (feb_kept + checks.n), 3))
print("REPEATS_BY_TYPE", sorted(tuple(r) for r in repeats.groupBy("event_type").count().collect()))
print("REPEATS_BY_TYPE_IN_WINDOWS", sorted(tuple(r) for r in in_win.where(F.col("kind") == "repeat")
                                           .groupBy("event_type").count().collect()))
days = (both.groupBy(F.to_date("ts").alias("d")).pivot("kind", ["kept", "repeat"]).count()
        .na.fill(0).orderBy("d").collect())
for r in days:
    print("DAY", r.d, f"{r.d:%a}", "kept", r.kept, "repeat", r.repeat,
          "repeat_share_of_raw_pct", round(100 * r.repeat / (r.kept + r.repeat), 3))
spark.stop()
