"""Events to keep, deduplicated and clustered by day in one shuffle (redesign STEP 3).

Before: every classified row was cached (107.9M rows, 4.5 GB spilled to disk, stage of 543 s), then
Iceberg shuffled every row again by day before the write (10 GB). Now one shuffle does both:

    valid rows -> _day = to_date(event_ts) -> repartition(_day)
               -> groupBy(_day, every business column).agg(min(raw_key), count)

The groupBy keys include _day, so the repartition by _day already satisfies it: no second exchange.
The table's write.distribution-mode is none and fanout is on (ddl/events_write_layout.sql), so Iceberg
adds no shuffle either, and no sort: each task holds whole days and writes them as they come.

Why this keeps the same rows as the old rule (lowest (source_file, row_index) per event_id):
  * precondition, checked once on the raw data (work/probes/probe_dedupe_precondition.py, evidence/
    step3_precondition_*.txt): copies of an event_id are identical in every business column, so one
    group per business row is one group per event_id;
  * min(raw_key) = min(file_id * 2^32 + row_index) is the lowest (file_id, row_index), and file_ids
    are in path order (source_files.require_path_order stops the run otherwise), so it is the lowest
    (source_file, row_index). A bigint minimum keeps the aggregate a hash aggregate (no sort);
    min(struct(...)) would not.
Reason precedence is unchanged (load_events docstring): rows with a NULL event_id or event_ts are
removed before grouping (INVALID_VALUE wins), and history bounds are applied after grouping, so a
later copy of an out-of-history event is still DUPLICATE_EVENT and only the kept copy is
OUT_OF_HISTORY. The rejected rows themselves come from load_events.reject_rows, which ranks only the
candidates, as before.
"""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

import config

# Every column of the curated row that comes from the raw row, i.e. all but the row identity.
BUSINESS = ("event_id", "session_id", "customer_id", "product_id", "event_type", "event_type_raw",
            "event_ts", "price_pesewas", "device", "city", "referrer", "order_id", "app_version",
            "platform")
ROW_INDEX_MASK = 0xFFFFFFFF          # low 32 bits of raw_key (row_identity.raw_key)


def in_history() -> Column:
    return ((F.col("event_ts") >= F.lit(config.HISTORY_START).cast("timestamp"))
            & (F.col("event_ts") < F.lit(config.HISTORY_END_EXCLUSIVE).cast("timestamp")))


def kept_rows(events: DataFrame) -> DataFrame:
    """One row per event to keep, with the lowest copy's identity and _copies (rows it stands for).

    events: row_identity.identify output. Lazy: the caller filters (month) before and writes after.
    """
    valid = events.where(F.col("event_id").isNotNull() & F.col("event_ts").isNotNull())
    return (valid.withColumn("_day", F.to_date("event_ts"))
            .repartition("_day")
            .groupBy("_day", *BUSINESS)
            .agg(F.min("raw_key").alias("raw_key"), F.count(F.lit(1)).alias("_copies"))
            .where(in_history())
            .withColumn("file_id", F.shiftright("raw_key", 32).cast("int"))
            .withColumn("row_index", F.col("raw_key").bitwiseAND(F.lit(ROW_INDEX_MASK)))
            .drop("_day"))
