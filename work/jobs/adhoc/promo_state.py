"""Read-only state of step 5 (promotion lift): promo_windows and promo_performance. Writes nothing.

Usage: spark-submit promo_state.py <dev|history>
Prints comments (missing ones listed), row counts, snapshots, lineage, a fingerprint per table
(rows + sum of xxhash64 over every column except loaded_run_id, as decimal(38,0)), and the
pending share of net revenue in each Black Friday's own and comparison windows (ADR-001).
For the rerun check, diff two outputs without the lines starting "ID ".
"""
import sys
sys.path.insert(0, "/home/jovyan/work/jobs")
import config
from common.lake import table_comment
from pyspark.sql import functions as F

ns = config.namespace(sys.argv[1])
spark = config.spark_session("promo_state")
for name in ("promo_windows", "promo_performance"):
    t = f"{ns}.{name}"
    cols = spark.sql(f"DESCRIBE TABLE {t}").collect()
    data_cols = [r.col_name for r in cols if r.col_name and not r.col_name.startswith("#") and r.data_type]
    missing = [r.col_name for r in cols if r.col_name in data_cols and not (r.comment or "").strip()]
    print(f"COMMENTS {name} columns {len(set(data_cols))} without comment {missing} | table comment set",
          bool(table_comment(spark, t)))
    df = spark.table(t)
    keep = [c for c in df.columns if c != "loaded_run_id"]
    fp = df.agg(F.count("*").alias("rows"),
                F.sum(F.xxhash64(*keep).cast("decimal(38,0)")).alias("checksum")).first()
    print(f"FP {name} rows {fp.rows} checksum {fp.checksum}")
    snaps = spark.sql(f"SELECT count(*) AS n FROM {t}.snapshots").first().n
    lin = df.select("events_snapshot_id", "order_lines_snapshot_id", "loaded_run_id").distinct().collect()
    print(f"ID {name} snapshots {snaps} lineage {[r.asDict() for r in lin]}")
print("COMMENT base_net_revenue_ghs:", [r.comment for r in spark.sql(f"DESCRIBE TABLE {ns}.promo_performance").collect()
      if r.col_name == "base_net_revenue_ghs"][0][-60:])
refs = {t: spark.sql(f"SELECT snapshot_id FROM {ns}.{t}.refs WHERE name = 'main'").first().snapshot_id
        for t in ("events", "order_lines")}
lin = spark.table(f"{ns}.promo_performance").select("events_snapshot_id", "order_lines_snapshot_id").first()
print("LINEAGE_IS_CURRENT", lin.events_snapshot_id == refs["events"], lin.order_lines_snapshot_id == refs["order_lines"])
w = spark.table(f"{ns}.promo_windows")
print("WINDOWS used/skip", sorted((r.skip_reason or "used", r.n) for r in
      w.groupBy("skip_reason").agg(F.count("*").alias("n")).collect()))
bf = spark.table(f"{ns}.promotions").where("window_minutes = 1440").select("promo_code")
print("BLACK_FRIDAY pending share of net revenue (own window, then each comparison window):")
for r in (w.join(bf, "promo_code").where("used").orderBy("promo_code", "weeks_before")
          .select("promo_code", "weeks_before", "window_start", "net_revenue_ghs", "pending_net_revenue_ghs",
                  F.round(100 * F.try_divide(F.col("pending_net_revenue_ghs"), F.col("net_revenue_ghs")), 1).alias("pending_pct"))
          .collect()):
    print("  ", r.promo_code, r.weeks_before, r.window_start.date(), r.net_revenue_ghs, r.pending_pct)
print("PERF_TOTALS", spark.table(f"{ns}.promo_performance").agg(
    F.count("*").alias("rows"), F.sum("baseline_windows").alias("windows"), F.sum("coded_lines").alias("coded"),
    F.sum("net_revenue_ghs").alias("net"), F.sum("lift_net_revenue_ghs").alias("lift_net")).first().asDict())
