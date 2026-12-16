"""Shared Iceberg helpers: create tables from ddl/*.sql, replace data, record rejects.

Every curated table is created from its DDL file, which carries the table and column
COMMENTs, so the descriptions Adwoa and Module 5B read in SQL live in one reviewed place.
"""

import re
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

DDL_DIR = Path(__file__).resolve().parents[1] / "ddl"     # work/jobs/ddl

REJECT_COLUMNS = ["source", "source_file", "source_row", "reason_code", "reason_detail",
                  "data_month", "payload", "run_id", "rejected_at"]


def new_run_id() -> str:
    """Sortable, unique run id, e.g. 20261215T120000Z-1a2b3c4d."""
    return f"{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}-{uuid4().hex[:8]}"


def ensure_table(spark: SparkSession, ns: str, name: str) -> str:
    """Create namespace and table from ddl/<name>.sql if missing. Returns 'ns.name'."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {ns}")
    spark.sql((DDL_DIR / f"{name}.sql").read_text(encoding="utf-8").format(ns=ns))
    return f"{ns}.{name}"


def sql_statements(name: str, ns: str) -> list[str]:
    """Statements of ddl/<name>.sql with {ns} filled; ';' ends a statement only at a line end, '--' lines dropped."""
    sql = (DDL_DIR / f"{name}.sql").read_text(encoding="utf-8").format(ns=ns)
    bodies = ("\n".join(ln for ln in st.splitlines() if not ln.startswith("--")).strip()
              for st in re.split(r";[ \t]*\r?$", sql, flags=re.MULTILINE))
    return [b for b in bodies if b]


DDL_COLUMN = re.compile(r"^  (\w+)\s+[A-Z][^']*COMMENT '((?:[^']|'')*)'", re.MULTILINE)


def sync_column_comments(spark: SparkSession, ns: str, name: str) -> list[str]:
    """Make an existing table's column comments equal ddl/<name>.sql (metadata only, no data rewrite).

    CREATE TABLE IF NOT EXISTS never updates a table that exists, so a reworded COMMENT in the DDL
    would otherwise never reach Adwoa. Only differing comments are altered; returns their columns.
    """
    table = f"{ns}.{name}"
    ddl = (DDL_DIR / f"{name}.sql").read_text(encoding="utf-8")
    current = {r.col_name: r.comment or "" for r in spark.sql(f"DESCRIBE TABLE {table}").collect()}
    changed = []
    for column, literal in DDL_COLUMN.findall(ddl):
        if column in current and current[column] != literal.replace("''", "'"):
            spark.sql(f"ALTER TABLE {table} ALTER COLUMN {column} COMMENT '{literal}'")
            changed.append(column)
    return changed


def table_comment(spark: SparkSession, table: str) -> str:
    rows = spark.sql(f"DESCRIBE TABLE EXTENDED {table}").collect()
    return next((r.data_type or "" for r in rows if r.col_name == "Comment"), "")


def column_comment(spark: SparkSession, table: str, column: str) -> str:
    rows = spark.sql(f"DESCRIBE TABLE {table}").collect()
    return next((r.comment or "" for r in rows if r.col_name == column), "")


def current_snapshot(spark: SparkSession, table: str) -> int | None:
    """Id of the table's current snapshot (the main branch), or None for a table never written.

    Read from the refs, not the newest committed_at: after a rollback the current snapshot is
    an older one (step-4 code review, PHASES.md 4.11).
    """
    snap = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'").first()
    return snap.snapshot_id if snap else None


def replace_all(df: DataFrame, table: str, distribution: str | None = None) -> None:
    """Replace every row of a table, partitioned or not, in one atomic commit (rerun-safe).

    Readers see the old rows or the new rows, never a mix. A single-month reprocess
    (Phase 3 step 6) uses a month-scoped overwrite instead, never this.
    distribution: Iceberg's write option distribution-mode for this write only; None keeps the
    table's setting (Iceberg's default for a partitioned table shuffles rows by partition first).
    "none" skips that shuffle, so each task writes a file per partition it holds: follow it
    with compact() (tuning fix 4).
    """
    writer = df.writeTo(table)
    if distribution is not None:
        writer = writer.option("distribution-mode", distribution)
    writer.overwrite(F.lit(True))


COMPACT_MIN_INPUT_FILES = 2     # a partition already in one file is left alone


def compact(spark: SparkSession, table: str) -> dict:
    """Bin-pack each partition's data files up to the table's target file size, in one commit.

    Same rows, fewer files (tuning fix 4): after a write without a shuffle this restores one file
    per month on our sizes. Returns the procedure's counts (files rewritten and added).
    """
    catalog = table.split(".", 1)[0]     # full name: a short one logs a CATALOG_NOT_FOUND trace
    row = spark.sql(f"CALL {catalog}.system.rewrite_data_files(table => '{table}', "
                    f"options => map('min-input-files', '{COMPACT_MIN_INPUT_FILES}'))").first()
    return row.asDict() if row else {}


def replace_range(df: DataFrame, table: str, column: str, start, end) -> None:
    """Replace the rows with column in [start, end) by df, in one atomic commit (decision 6.2).

    For a single-month reprocess: start and end are month bounds, so with months() partitioning
    the commit replaces exactly that month's files and leaves every other file in place. Unlike
    overwritePartitions(), an empty df still removes the month's old rows. Iceberg refuses the
    commit if df holds a row outside the range.
    """
    lo, hi = F.lit(start).cast("timestamp"), F.lit(end).cast("timestamp")
    df.writeTo(table).overwrite((F.col(column) >= lo) & (F.col(column) < hi))


class MonthShrinkError(RuntimeError):
    """A month run would leave the month with fewer rows than it has. Nothing has been written."""


def require_no_shrink(spark: SparkSession, table: str, column: str, start, end, new_rows: int,
                      allow: bool) -> int:
    """Stop before a month overwrite that would lose rows (code review 2026-12-16, decision 6.12).

    A month run reads only the month's read set, so a row of the month filed outside it (later than the
    read set allows) would vanish, and the month reconciliation, which reads the same set, would balance.
    The raw exports never change, so a rerun must keep at least the rows it has; fewer means the read
    set missed some. allow (--allow-shrink) accepts it on purpose. Returns the rows the month had.
    """
    lo, hi = F.lit(start).cast("timestamp"), F.lit(end).cast("timestamp")
    current = spark.table(table).where((F.col(column) >= lo) & (F.col(column) < hi)).count()
    if new_rows < current and not allow:
        raise MonthShrinkError(f"{table}: the month would go from {current:,} to {new_rows:,} rows; rows filed "
                               f"outside the month's read set may be missed. Run a full rebuild, or rerun with "
                               f"--allow-shrink if the loss is intended.")
    return current


def _as_col(value: str | Column) -> Column:
    return value if isinstance(value, Column) else F.lit(value)


def reject_frame(df: DataFrame, source: str | Column, reason_code: str | Column,
                 reason_detail: Column, data_month: Column, run_id: str,
                 payload: Column | None = None) -> DataFrame:
    """Shape raw rows (which carry source_file and source_row) as rejects rows.

    source and reason_code are a literal for the whole frame, or a column when they vary
    per row (e.g. events from two platforms). payload defaults to the frame's own columns
    as JSON; columns whose name starts with '_' are helpers and stay out of it. A step
    whose frame is already reshaped passes the raw fields itself.
    """
    if payload is None:
        raw_columns = [c for c in df.columns
                       if c not in ("source_file", "source_row") and not c.startswith("_")]
        payload = F.to_json(F.struct(*raw_columns))
    return df.select(
        _as_col(source).alias("source"), "source_file", F.col("source_row").cast("bigint"),
        _as_col(reason_code).alias("reason_code"), reason_detail.alias("reason_detail"),
        data_month.alias("data_month"), payload.alias("payload"),
        F.lit(run_id).alias("run_id"), F.current_timestamp().alias("rejected_at"))


def replace_rejects(spark: SparkSession, ns: str, sources: list[str],
                    rejects: DataFrame | None, month: str | None = None) -> None:
    """Drop earlier rejects for these sources (only data_month = month, if given), then append.

    Two commits: a reader between them sees no rejects for these sources; the
    reconciliation runs after both, so its result is unaffected. Rerun-safe.
    """
    table = ensure_table(spark, ns, "rejects")
    listed = ", ".join(f"'{s}'" for s in sources)
    in_month = f" AND data_month = '{month}'" if month else ""
    spark.sql(f"DELETE FROM {table} WHERE source IN ({listed}){in_month}")
    if rejects is not None:
        rejects.select(*REJECT_COLUMNS).writeTo(table).append()
