"""Read-only state of step 4 (corrections): order_lines before/after by time travel, corrections_applied,
corrections rejects, the latest reconciliation run. Writes nothing.

Usage: spark-submit corrections_state.py <dev|history> [<before_snapshot> <after_snapshot>]
The optional snapshot ids choose the two versions fingerprinted (time travel), e.g.
an earlier run's tag and MERGE snapshot. Fingerprints hash every column except loaded_run_id,
which differs on every run by design.
For the rerun check, diff two outputs without the lines starting "ID " (snapshot and run ids
change by design on every run).
"""
import sys
sys.path.insert(0, "/home/jovyan/work/jobs")
import config
from steps import apply_corrections as ac
from common.lake import column_comment, table_comment
from pyspark.sql import functions as F

ns = config.namespace(sys.argv[1]); t = f"{ns}.order_lines"; ca = f"{ns}.corrections_applied"
spark = config.spark_session("corrections_state")

if len(sys.argv) == 4:
    versions = (("FP_BEFORE", sys.argv[2]), ("FP_AFTER", sys.argv[3]))
else:
    versions = None
refs = {r.name: r.snapshot_id for r in spark.sql(f"SELECT name, snapshot_id FROM {t}.refs").collect()}
main = spark.sql(f"""SELECT snapshot_id, parent_id, operation, summary FROM {t}.snapshots
                     WHERE snapshot_id = {refs['main']}""").first()
s = main.summary
print("ID REFS", refs, "| main parent", main.parent_id)
print("TAG_IS_PARENT_OF_MAIN", refs.get(ac.TAG) == main.parent_id, "| main is not the tag", refs["main"] != refs.get(ac.TAG))
print("MERGE_SNAPSHOT operation", main.operation, "| added-records", s.get("added-records"), "deleted-records",
      s.get("deleted-records"), "total-records", s.get("total-records"), "| added-data-files", s.get("added-data-files"),
      "deleted-data-files", s.get("deleted-data-files"), "total-data-files", s.get("total-data-files"))

cols = spark.sql(f"DESCRIBE TABLE {ca}").where("col_name not like '#%' and col_name != ''").collect()
props = {r.col_name: r.data_type for r in spark.sql(f"DESCRIBE TABLE EXTENDED {ca}").collect()}
print("COMMENTS corrections_applied columns", len(cols), "without comment", [r.col_name for r in cols if not r.comment],
      "| table comment:", (props.get("Comment") or "")[:80])
print("NO_CHANGE_IN_COMMENTS rejects.reason_code", "NO_CHANGE" in column_comment(spark, f"{ns}.rejects", "reason_code"),
      "| corrections_applied table", "NO_CHANGE" in table_comment(spark, ca))
print("CORRECTIONS_APPLIED", spark.table(ca).agg(
    F.count("*").alias("rows"), F.countDistinct(*ac.KEY).alias("lines"),
    F.sum("discount_change_ghs").alias("change_sum"), F.sum((F.col("discount_before_ghs") != 0).cast("int")).alias("before_not_zero"),
    F.min("discount_after_ghs").alias("min_after"), F.max("discount_after_ghs").alias("max_after")).first())
ids = spark.table(ca).select("before_snapshot_id", "after_snapshot_id", "applied_run_id").distinct().collect()
print("ID CORRECTIONS_APPLIED snapshots/run", [tuple(r) for r in ids])
print("APPLIED_IDS_MATCH_REFS", len(ids) == 1 and (ids[0].before_snapshot_id, ids[0].after_snapshot_id) == (refs.get(ac.TAG), refs["main"]))
print("APPLIED_BY_MONTH_CHANNEL", sorted(tuple(r) for r in spark.table(ca).join(
    spark.table(t).select(*ac.KEY, F.date_format("order_ts", "yyyy-MM").alias("m"), "channel"), ac.KEY)
    .groupBy("m", "channel").agg(F.count("*"), F.sum("discount_change_ghs")).collect()))

rej = spark.table(f"{ns}.rejects").where(F.col("source") == ac.SOURCE)
print("CORRECTIONS_REJECTS", sorted(tuple(r) for r in rej.groupBy("reason_code").agg(
    F.count("*"), F.sum(F.get_json_object("payload", "$.correct_discount_ghs").cast("decimal(12,2)"))).collect()))
print("ID CORRECTIONS_REJECTS runs", [r.run_id for r in rej.select("run_id").distinct().collect()])

rec = spark.table(f"{ns}.reconciliation")
last = rec.agg(F.max("run_id")).first()[0]
lr = rec.where(F.col("run_id") == last)
print("ID RECON_LAST_RUN", last)
print("RECON_LAST_RUN rows", lr.count(), "unbalanced", lr.where(~F.col("balance_ok")).count(), "| corrections",
      [tuple(r) for r in lr.where(F.col("source") == ac.SOURCE).select("raw_rows", "curated_rows", "rejected_rows", "rejected_by_reason", "balance_ok").collect()])

print("TOTALS before (VERSION AS OF tag)", ac.totals(spark, t, f"'{ac.TAG}'"))
print("TOTALS after  (main)", ac.totals(spark, t, str(refs["main"])))
key = F.xxhash64(*[c for c in spark.table(t).columns if c != "loaded_run_id"]).cast("decimal(38,0)")
for label, version in versions or (("FP_BEFORE", f"'{ac.TAG}'"), ("FP_AFTER", str(refs["main"]))):
    rows = (spark.sql(f"SELECT * FROM {t} VERSION AS OF {version}").groupBy(F.date_format("order_ts", "yyyy-MM").alias("m"))
            .agg(F.count("*").alias("n"), F.sum("discount_ghs").alias("d"), F.sum(key).alias("c")).orderBy("m").collect())
    print(label, "lines", sum(r.n for r in rows), "months", len(rows))
    for r in rows:
        print("  ", label, r.m, r.n, r.d, r.c)
spark.stop()
