"""The mid-lab change (Phase 5) on existing tables, metadata only and safe to repeat.

  partition_events_by_day  events: REPLACE PARTITION FIELD months(event_ts) WITH days(event_ts)
                           (decision 5.3); older data files keep the month spec, nothing is rewritten.
  add_correction_reason    order_lines: ADD COLUMNS correction_reason (decision 5.1), with its
                           COMMENT from ddl/order_lines.sql; no backfill.

Each checks the table first and does nothing when the change is already there, so the loads call
them right after ensure_table (decision 5.4): a table created from nothing ends with the same spec
and schema as an evolved one. work/jobs/change_request.py applies both on their own, which is how the
change is first made and proved (work/tests/check_change_request.py after-alter).
"""

from pyspark.sql import SparkSession

from common.lake import sql_statements, sync_column_comments

DAY_SPEC = "days(event_ts)"


def partitioning(spark: SparkSession, table: str) -> str:
    """The table's current partition spec as DESCRIBE TABLE prints it, e.g. 'months(event_ts)'."""
    rows = spark.sql(f"DESCRIBE TABLE {table}").collect()
    start = next((i for i, r in enumerate(rows) if r.col_name.strip() == "# Partitioning"), None)
    if start is None:
        return ""
    return ", ".join(r.data_type for r in rows[start + 1:] if r.col_name.startswith("Part "))


def partition_events_by_day(spark: SparkSession, ns: str) -> bool:
    """Evolve events to day partitions if still by month. True when it changed the table."""
    table = f"{ns}.events"
    if partitioning(spark, table) == DAY_SPEC:
        return False
    for body in sql_statements("events_partition_by_day", ns):
        spark.sql(body)
    sync_column_comments(spark, ns, "events")       # event_ts comment names both specs
    return True


def add_correction_reason(spark: SparkSession, ns: str) -> bool:
    """Add order_lines.correction_reason if missing, then its COMMENT. True when it changed the table."""
    table = f"{ns}.order_lines"
    added = "correction_reason" not in spark.table(table).columns
    if added:
        for body in sql_statements("order_lines_add_correction_reason", ns):
            spark.sql(body)
    return bool(sync_column_comments(spark, ns, "order_lines")) or added
