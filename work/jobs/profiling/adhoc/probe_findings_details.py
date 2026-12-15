"""Ad-hoc probe for data_findings.md (read only): re-export status direction,
new-platform ID length switch dates, Lagos share by month, Black Friday 2025 lines
per export. Usage: spark-submit probe_findings_details.py <dev|history>"""
import sys
from pathlib import Path
sys.path[:0] = [str(Path(__file__).resolve().parents[1]), str(Path(__file__).resolve().parents[2])]
import config, readers  # noqa: E402
from common.logs import get_logger  # noqa: E402

log = get_logger("probe_findings_details")
from pyspark.sql import functions as F  # noqa: E402

spark = config.spark_session("phase1_probe_findings_details")
spark.sparkContext.setLogLevel("WARN")
root = config.dataset_dir(sys.argv[1])
o = readers.orders(spark, root)
key = ["order_id", "line_no"]
a = o.where("export_date = '2025-12-02'").select(*key, F.col("status").alias("status_dec02"))
b = o.where("export_date = '2026-01-05'").select(*key, F.col("status").alias("status_jan05"))
log.info("STATUS_CHANGE_DEC02_TO_JAN05")
a.join(b, key).where("status_dec02 <> status_jan05").groupBy("status_dec02", "status_jan05").count().orderBy(F.desc("count")).show()
log.info("BLACKFRI25_LINES_BY_EXPORT")
o.where("promo_code = 'BLACKFRI25'").groupBy("export_date").count().show()
n = readers.clickstream(spark, root, "new").withColumn("ts", F.col("event_ts").cast("timestamp_ntz"))
log.info("NEW_ID_LENGTHS")
n.groupBy(F.length("event_id").alias("event_id_len"), F.length("session_id").alias("session_id_len")) \
 .agg(F.count("*").alias("rows"), F.min("ts").alias("first"), F.max("ts").alias("last")).orderBy("first").show(truncate=False)
log.info("LAGOS_SHARE_BY_MONTH")
o.groupBy(F.date_format("order_ts", "yyyy-MM").alias("month")) \
 .agg(F.round(F.avg((F.col("city") == "Lagos").cast("double")) * 100, 2).alias("lagos_pct")).orderBy("month").show(30)
spark.stop()
