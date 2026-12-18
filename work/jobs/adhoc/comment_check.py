"""Read-only: the stored data_month comment of lake.kk_dev.reconciliation (review point 1)."""
import sys
sys.path.insert(0, "/home/jovyan/work/jobs")
import config
spark = config.spark_session("comment_check")
for r in spark.sql("DESCRIBE TABLE lake.kk_dev.reconciliation").collect():
    if r.col_name == "data_month":
        print("DATA_MONTH_COMMENT", r.comment)
spark.stop()
