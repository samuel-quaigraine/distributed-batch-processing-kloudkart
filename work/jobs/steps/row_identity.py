"""Numeric raw-row identity for events (redesign STEP 1): file_id, row_index and raw_key, never the path.

The path text (about 90 bytes) was on every one of 107.5M rows through the cache, the duplicate check
and the write shuffle (9.8 GB; evidence/final_root_causes.md, root cause 2; probe P1). Here the path is
swapped for a 4-byte file_id straight after the read, by a broadcast join on the ~9,300-row
source_files, and dropped before any shuffle, cache or join. raw_key = file_id * 2^32 + row_index is the
exact raw row in 8 bytes (probe P2: row_index starts at 0, has no gaps, is stable across reads).
Where people need the path (the reject detail, the reconciliation's raw side) it is joined back on the
few rows concerned.
"""

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from common.lake import sql_statements, sync_column_comments


class RowIdentityMigrationError(RuntimeError):
    """events still has source_file, and this run cannot rewrite every row. Nothing has been written."""


def raw_key(file_id: str = "file_id", row_index: str = "row_index") -> Column:
    return F.shiftleft(F.col(file_id).cast("bigint"), 32).bitwiseOR(F.col(row_index))


def identify(events: DataFrame, ids: DataFrame) -> DataFrame:
    """Raw rows with source_file/source_row -> file_id/row_index/raw_key, the path dropped at once.

    A left join: a path missing from source_files keeps a NULL file_id, which the reconciliation
    then reports as unbalanced, instead of the row vanishing.
    """
    return (events.join(F.broadcast(ids), "source_file", "left").drop("source_file")
            .withColumnRenamed("source_row", "row_index").withColumn("raw_key", raw_key()))


def with_paths(df: DataFrame, paths: DataFrame) -> DataFrame:
    """file_id/row_index -> source_file/source_row, for the reconciliation's path-keyed checks."""
    return (df.join(F.broadcast(paths), "file_id", "left").drop("file_id")
            .withColumnRenamed("row_index", "source_row"))


def migrate_events(spark: SparkSession, ns: str, full_rebuild: bool) -> bool:
    """Swap events' source_file/source_row for file_id/row_index/raw_key (metadata only), once.

    Only before a full rebuild: rows already in the table get file_id NULL, and only a rebuild
    rewrites them all. A month run on an unmigrated table stops with a clear message instead.
    """
    table = f"{ns}.events"
    if "source_file" not in spark.table(table).columns:
        return False
    if not full_rebuild:
        raise RowIdentityMigrationError(
            f"{table} still stores source_file; run a full rebuild once (build_history.py without "
            "--month or --from-step) to move it to file_id/row_index/raw_key")
    for body in sql_statements("events_row_identity", ns):
        spark.sql(body)
    sync_column_comments(spark, ns, "events")
    return True
