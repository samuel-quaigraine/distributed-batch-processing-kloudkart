"""Read-only: order exports V1 (to 2025-07-02) against V2 (from 2025-08-02), check by check.

Usage: spark-submit orders_by_version.py <dev|history>
Closes the Phase 1 gap: the order profile pooled both export contracts except for row counts,
customer_id patterns and the F-02 shift. Raw rows read with the explicit contract schemas from
the gate's file list; "lines" = one row per (order_id, line_no) with the latest exported_at
(F-01 rule), so the November 2025 re-export does not double V2's shares. Days by raw order_ts.
"""
import sys
sys.path.insert(0, "/home/jovyan/work/jobs")
import config
from schema_gate import run_gate
from steps import load_order_lines as lo
from pyspark.sql import Window
from pyspark.sql import functions as F

ns = config.namespace(sys.argv[1])
checked, _ = run_gate(config.dataset_dir(sys.argv[1]))
spark = config.spark_session("orders_by_version")
raw = lo.read_exports(spark, lo.files_by_contract(checked))
latest = Window.partitionBy("order_id", "line_no").orderBy(F.col("exported_at").desc(), F.col("source_file").desc())
lines = (raw.withColumn("_n", F.row_number().over(latest)).where("_n = 1")
         .withColumn("v", F.concat(F.lit("V"), F.col("schema_version"))).cache())
v = "v"


def shares(col: str) -> None:
    rows = lines.groupBy(v, col).count().withColumn(
        "pct", F.round(100 * F.col("count") / F.sum("count").over(Window.partitionBy(v)), 2)).orderBy(v, F.desc("count")).collect()
    for r in rows:
        print("SHARE", col, r.v, r[col], r["count"], f"{r.pct}%")


print("ROWS raw", sorted(tuple(r) for r in raw.groupBy("schema_version").count().collect()))
print("LINES_ORDERS", [tuple(r) for r in lines.groupBy(v).agg(
    F.count("*").alias("lines"), F.countDistinct("order_id").alias("orders"),
    F.round(F.count("*") / F.countDistinct("order_id"), 3).alias("lines_per_order"),
    F.min("order_ts_raw").cast("string"), F.max("order_ts_raw").cast("string")).orderBy(v).collect()])
cols = [c for c in raw.columns if c not in ("source_file", "source_row", "schema_version")]
print("NULLS", [tuple(r) for r in lines.groupBy(v).agg(*[F.sum(F.col(c).isNull().cast("int")).alias(c) for c in cols]).orderBy(v).collect()])
print("NULL_COLUMNS", cols)
for c in ("channel", "status", "city"):
    shares(c)
print("VALUES", [r.asDict() for r in lines.groupBy(v).agg(
    F.min("quantity").alias("qty_min"), F.max("quantity").alias("qty_max"), F.round(F.avg("quantity"), 3).alias("qty_avg"),
    F.min("unit_price_ghs").alias("price_min"), F.max("unit_price_ghs").alias("price_max"),
    F.min("discount_ghs").alias("disc_min"), F.max("discount_ghs").alias("disc_max"),
    F.sum((F.col("discount_ghs") > F.col("quantity") * F.col("unit_price_ghs")).cast("int")).alias("disc_gt_line"),
    F.sum((F.col("discount_ghs") > 0).cast("int")).alias("disc_pos"),
    F.sum(((F.col("discount_ghs") > 0) & F.col("promo_code").isNull()).cast("int")).alias("disc_without_promo"),
    F.sum(F.col("promo_code").isNotNull().cast("int")).alias("promo_lines"),
    F.sum((F.col("promo_code") == "FREEGIFT").cast("int")).alias("freegift")).orderBy(v).collect()])
promo = lines.where(F.col("promo_code").isNotNull() & (F.col("promo_code") != "FREEGIFT"))
print("PROMO_ZERO_DISCOUNT_BY_CHANNEL", sorted(tuple(r) for r in promo.groupBy(v, "channel").agg(
    F.count("*").alias("promo_lines"), F.sum((F.col("discount_ghs") == 0).cast("int")).alias("zero_discount")).collect()))
promos = spark.table(f"{ns}.promotions").select("promo_code", "discount_pct")
rate = (promo.join(promos, "promo_code").where("discount_ghs > 0")
        .withColumn("rate_pct", F.round(100 * F.col("discount_ghs") / (F.col("quantity") * F.col("unit_price_ghs")), 0)))
print("DISCOUNT_RATE_VS_ADVERTISED", sorted(tuple(r) for r in rate.groupBy(
    v, (F.col("rate_pct") == F.col("discount_pct")).alias("equal")).count().collect()))
lp = spark.table(f"{ns}.products").select("product_id", "list_price_ghs")
print("UNIT_VS_LIST", sorted(tuple(r) for r in lines.join(lp, "product_id", "left").groupBy(
    v, F.when(F.col("list_price_ghs").isNull(), "no_product").when(F.col("unit_price_ghs") == 0, "zero")
    .when(F.col("unit_price_ghs") == F.col("list_price_ghs"), "equal").otherwise("differs").alias("k")).count().collect()))
day = F.to_date("order_ts_raw")
print("SWITCH_DAYS", [tuple(map(str, r)) for r in lines.where(
    (day >= F.lit("2025-06-28")) & (day <= F.lit("2025-07-27"))).groupBy(day.alias("d"), v).agg(
    F.countDistinct("order_id").alias("orders"), F.count("*").alias("lines")).orderBy("d", v).collect()])
month = F.date_format("order_ts_raw", "yyyy-MM")
for col in ("status", "channel"):
    piv = lines.groupBy(month.alias("m"), v).pivot(col).count().na.fill(0).orderBy("m").collect()
    for r in piv:
        d = r.asDict(); tot = sum(x for k, x in d.items() if k not in ("m", "v"))
        print("MONTH", col, d["m"], d["v"], {k: f"{100 * x / tot:.1f}%" for k, x in d.items() if k not in ("m", "v")})
spark.stop()
