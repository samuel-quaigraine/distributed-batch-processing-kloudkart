"""INC-001 read-only state check: what did failed run 20261215T161144Z-34b1ac33 leave in the lake?

Usage: spark-submit inc001_state.py <dev|history>
Reads Iceberg metadata tables and counts only; writes nothing.
"""
import sys
sys.path.insert(0, "/home/jovyan/work/jobs")
import config
from steps import apply_corrections as ac
from pyspark.sql import functions as F

RUN = "20261215T161144Z-34b1ac33"
ds = sys.argv[1]; ns = config.namespace(ds); table = f"{ns}.order_lines"
spark = config.spark_session("inc001_state")

print("RUN", RUN, "namespace", ns)
print("TABLES", sorted(r.tableName for r in spark.sql(f"SHOW TABLES IN {ns}").collect()))
print("ORDER_LINES_SNAPSHOTS (newest first)")
for r in spark.sql(f"""SELECT snapshot_id, parent_id, committed_at, operation,
        summary['added-records'] added, summary['deleted-records'] deleted, summary['total-records'] total
        FROM {table}.snapshots ORDER BY committed_at DESC""").collect():
    print("  ", tuple(r))
print("ORDER_LINES_HISTORY (newest first)")
for r in spark.sql(f"SELECT made_current_at, snapshot_id, is_current_ancestor FROM {table}.history ORDER BY made_current_at DESC").collect():
    print("  ", tuple(r))
refs = spark.sql(f"SELECT name, type, snapshot_id FROM {table}.refs").collect()
print("ORDER_LINES_REFS", [tuple(r) for r in refs])
current = ac.current_snapshot(spark, table)
tag = [r.snapshot_id for r in refs if r.name == ac.TAG]
print("CURRENT_SNAPSHOT", current, "| tag", ac.TAG, "->", tag, "| tag on current:", bool(tag) and tag[0] == current)
print("CORRECTIONS_APPLIED_EXISTS", spark.catalog.tableExists(f"{ns}.corrections_applied"))
print("REJECTS_BY_SOURCE_RUN", sorted(tuple(r) for r in spark.table(f"{ns}.rejects")
      .groupBy("source", "run_id").count().collect()))
rec = spark.table(f"{ns}.reconciliation")
print("RECONCILIATION_ROWS_FOR_RUN", rec.where(F.col("run_id") == RUN).count())
print("RECONCILIATION_LAST_RUNS", sorted(tuple(r) for r in rec.groupBy("run_id")
      .agg(F.count("*").alias("rows"), F.sum((~F.col("balance_ok")).cast("int")).alias("unbalanced")).collect())[-3:])
print("CURRENT_TOTALS", ac.totals(spark, table, str(current)))
print("PROMO_LINES_ZERO_DISCOUNT_NOW", spark.table(table).where(F.col("promo_code").isNotNull()
      & (F.col("promo_code") != "FREEGIFT") & (F.col("discount_ghs") == 0)).count())
spark.stop()
