"""Ad-hoc probe (lead 6): app orders on 2026-04-30 at +0 and the last +60 ones. Read only."""
import sys
from pathlib import Path
sys.path[:0] = [str(Path(__file__).resolve().parents[1]), str(Path(__file__).resolve().parents[2])]
import config, readers  # noqa: E402
from common.logs import get_logger  # noqa: E402

log = get_logger("probe_shift_edge")
from check_order_ts_shift import matched, purchases  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

spark = config.spark_session("phase1_probe_shift_edge")
spark.sparkContext.setLogLevel("WARN")
root = config.dataset_dir(sys.argv[1])
j = matched(readers.orders(spark, root), purchases(readers.clickstream(spark, root, "old"),
                                                  readers.clickstream(spark, root, "new")))
app = j.where("channel = 'app'")
cols = ["event_ts", "order_ts", "minutes", "platform", "app_version"]
log.info("PLUS0_ON_LAST_DAY")
app.where("day = '2026-04-30' AND shift = 'plus_0'").select(cols).show(truncate=False)
log.info("EDGES")
app.where("shift = 'plus_60'").agg(F.min("event_ts"), F.max("event_ts"), F.min("order_ts"), F.max("order_ts")).show(truncate=False)
app.where("shift = 'plus_0'").where("event_ts >= '2026-04-30 22:00'").agg(F.min("event_ts"), F.min("order_ts")).show(truncate=False)
app.where("shift = 'plus_0'").where("event_ts < '2025-03-01'").agg(F.max("event_ts"), F.max("order_ts")).show(truncate=False)
spark.stop()
