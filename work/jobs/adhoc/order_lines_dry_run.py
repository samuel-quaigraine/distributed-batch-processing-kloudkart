"""Read-only dry run of steps/load_order_lines.py: classify, check, count. Writes nothing.

Usage: spark-submit order_lines_dry_run.py <dev|history>
Purchase times come from lake.<ns>.events (built in step 2). Balance per export file uses an
independent re-read (row ids and file path only), as decision 3.8 plans for reconciliation.
"""
import sys
sys.path.insert(0, "/home/jovyan/work/jobs")
import json
from collections import Counter
import config
from schema_gate import run_gate
from steps import load_order_lines as lo
from pyspark.sql import functions as F

dataset = sys.argv[1]
ns = config.namespace(dataset)
checked, _ = run_gate(config.dataset_dir(dataset))
files = lo.files_by_contract(checked)
gate = Counter({"file:" + c.path: c.rows for c in checked if c.source == lo.SOURCE})  # Spark reports file: URIs
spark = config.spark_session("order_lines_dry_run")
purchases = lo.purchase_times(spark.table(f"{ns}.events")).persist()
cl = lo.classify(lo.read_exports(spark, files), purchases).persist()
codes = [r.promo_code for r in spark.table(f"{ns}.promotions").select("promo_code").collect()]
lo.require_decidable(cl, codes)
print("DECIDABLE ok (no export tie, no unexplained gap, no unknown promo code)")
print("COUNTS", json.dumps(lo.outcome_counts(cl, spark.table(f"{ns}.products").select("product_id"))))
print("REJECT_MONTHS", sorted(tuple(r) for r in cl.where("_reason is not null").groupBy("_reason", "data_month").count().collect()))
print("STATUS_CHANGES", sorted(tuple(r) for r in cl.where("_reason = 'REEXPORT_DUPLICATE'")
      .groupBy(F.regexp_extract("_detail", "status (.*)$", 1).alias("change")).count().collect()))
print("SAMPLE_REEXPORT", cl.where("_reason = 'REEXPORT_DUPLICATE'").select("source_file", "source_row", "_detail").first())

kept = cl.where("_reason is null")
per_order = kept.groupBy("order_id").agg(F.count("*").alias("lines"), F.first("_purchase_events").alias("pe"),
                                          F.first(F.col("_purchase_ts_last").cast("long") - F.col("_purchase_ts").cast("long")).alias("spread_s"))
print("PURCHASE_SPREAD", per_order.agg(F.max("spread_s").alias("max_s"), F.sum((F.col("spread_s") > 60).cast("int")).alias("orders_over_60s"),
      F.sum(F.col("pe").isNull().cast("int")).alias("orders_without_event")).first())
print("EVENTS_PER_ORDER_VS_LINES", sorted(tuple(r) for r in per_order.groupBy(
    F.when(F.col("pe") == F.col("lines"), "equal").when(F.col("pe") > F.col("lines"), "more_events").otherwise("fewer_events").alias("k")).count().collect()))
print("PURCHASE_ORDERS_WITHOUT_LINES", purchases.join(kept.select("order_id").distinct(), "order_id", "left_anti").count())
print("GAP_MINUTES", sorted(tuple(r) for r in kept.groupBy("channel", "order_ts_rule", F.floor(F.col("_gap_s") / 60).alias("gap_min")).count().collect()))
moved = kept.where(F.date_format("order_ts", "yyyy-MM") != F.date_format("order_ts_raw", "yyyy-MM"))
print("MONTH_MOVED", sorted(tuple(r) for r in moved.groupBy(F.date_format("order_ts_raw", "yyyy-MM").alias("raw_m"),
      F.date_format("order_ts", "yyyy-MM").alias("m")).count().collect()))
print("KEPT_PER_MONTH", sorted(tuple(r) for r in kept.groupBy("data_month").count().collect()))

raw_ids = spark.read.schema(lo.RAW_SCHEMAS["ORDERS_V2"]).parquet(*files["ORDERS_V2"]).select(
    F.col("_metadata.file_path").alias("f")).unionByName(
    spark.read.schema(lo.RAW_SCHEMAS["ORDERS_V1"]).parquet(*files["ORDERS_V1"]).select(F.col("_metadata.file_path").alias("f")))
raw = {r.f: r["count"] for r in raw_ids.groupBy("f").count().collect()}
out = {(r.source_file, r.o): r["count"] for r in cl.groupBy("source_file", F.coalesce("_reason", F.lit("kept")).alias("o")).count().collect()}
bad = 0
for f in sorted(raw):
    k, rej = out.get((f, "kept"), 0), {o: n for (ff, o), n in out.items() if ff == f and o != "kept"}
    ok = raw[f] == k + sum(rej.values()) == gate[f]
    bad += not ok
    print("FILE", f.split("orders/")[-1], "gate", gate[f], "raw", raw[f], "kept", k, "rejected", rej, "OK" if ok else "FAIL")
print("FILES_UNBALANCED", bad, "of", len(raw))
spark.stop()
