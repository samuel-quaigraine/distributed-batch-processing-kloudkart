"""Read-only dry run of steps/apply_corrections.py: classify and predict, no tag, no MERGE.

Usage: spark-submit corrections_dry_run.py <dev|history>
Runs against the current lake.<ns>.order_lines (uncorrected while step 4 has never run).
"""
import sys
sys.path.insert(0, "/home/jovyan/work/jobs")
import config
from steps import apply_corrections as ac
from pyspark.sql import functions as F

ds = sys.argv[1]; ns = config.namespace(ds); table = f"{ns}.order_lines"
spark = config.spark_session("corrections_dry_run")
path = str(config.dataset_dir(ds) / "corrections/finance_corrections.csv")
cl = ac.classify(ac.type_corrections(ac.read_corrections_raw(spark, path)), spark.table(table)).cache()
ac.require_decidable(cl)
print("DECIDABLE ok (no conflicting values, no line already discounted)")
print("TABLE_TAGS", [tuple(r) for r in spark.sql(f"SELECT name, type, snapshot_id FROM {table}.refs").collect()])
print("OUTCOMES", sorted(tuple(r) for r in cl.groupBy(F.coalesce("_reason", F.lit("applied")).alias("o")).count().collect()))
print("REJECT_DETAILS", sorted(tuple(r) for r in cl.where("_reason is not null").groupBy("_reason", "_detail").count().collect()))
applied = cl.where("_reason is null")
print("APPLIED", applied.agg(F.count("*").alias("rows"), F.countDistinct("order_id", "line_no").alias("lines"),
      F.sum(F.col("correct_discount_ghs") - F.col("discount_before")).alias("discount_added"),
      F.min("correct_discount_ghs"), F.max("correct_discount_ghs")).first())
print("ORPHAN_SUM", cl.where("_reason = 'NO_MATCHING_LINE'").agg(F.sum("correct_discount_ghs")).first()[0])
promo0 = spark.table(table).where(F.col("promo_code").isNotNull() & (F.col("promo_code") != "FREEGIFT") & (F.col("discount_ghs") == 0))
print("PROMO_ZERO_DISCOUNT before", promo0.count(), "left after (not corrected)", promo0.join(applied.select(*ac.KEY), ac.KEY, "left_anti").count())
print("APPLIED_BY_CHANNEL_MONTH", sorted(tuple(r) for r in applied.join(spark.table(table).select(*ac.KEY, "channel", F.date_format("order_ts", "yyyy-MM").alias("m")), ac.KEY)
      .groupBy("channel", "m").count().collect()))
print("BEFORE_TOTALS", ac.totals(spark, table, str(spark.sql(f"SELECT snapshot_id FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1").first()[0])))
spark.stop()
