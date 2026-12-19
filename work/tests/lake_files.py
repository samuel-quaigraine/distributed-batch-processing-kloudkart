"""Shared helper for the checks: the data files of a table's current snapshot, by calendar month.

Works across partition evolution (Phase 5, decision 5.3): a file written under the month spec has
partition field <col>_month (months since 1970-01) and NULL in <col>_day; a file written under the
day spec has <col>_day (a date) and NULL in <col>_month. Iceberg's files table shows the union of
all specs' fields, so a file's month comes from whichever field is set.
"""

from datetime import date, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def month_label(n: int) -> str:
    """Iceberg months() partition value (months since 1970-01) as yyyy-MM."""
    years_since_1970, month_index = divmod(n, 12)          # month_index 0 = January
    return f"{1970 + years_since_1970}-{month_index + 1:02d}"


def _day_month(value) -> str:
    """A days() partition value as yyyy-MM: a date, or days since 1970-01-01."""
    day = value if isinstance(value, date) else date(1970, 1, 1) + timedelta(days=int(value))
    return day.strftime("%Y-%m")


def files(spark: SparkSession, table: str) -> list[dict]:
    """[{month, file_path, spec_id}] for every data file of the table's current snapshot.

    A file of the month spec is dated by its <col>_month field; a file of the day spec has that
    field NULL and is dated by its <col>_day field. A file with neither stops the check.
    """
    meta = spark.table(f"{table}.files")
    fields = [f.name for f in meta.schema["partition"].dataType.fields]
    month_fields = [f for f in fields if f.endswith("_month")]
    day_fields = [f for f in fields if f.endswith("_day")]
    cols = [F.col("partition").getField(f).alias(f) for f in month_fields + day_fields]
    out = []
    for r in meta.select("file_path", "spec_id", *cols).collect():
        months = [r[f] for f in month_fields if r[f] is not None]
        days = [r[f] for f in day_fields if r[f] is not None]
        if months:
            label = month_label(months[0])
        elif days:
            label = _day_month(days[0])
        else:
            raise ValueError(f"{table}: file without a month or day partition value: {r.file_path}")
        out.append({"month": label, "file_path": r.file_path, "spec_id": r.spec_id})
    return out


def file_sets(spark: SparkSession, table: str) -> dict[str, list[str]]:
    """{month: sorted data-file paths} of the current snapshot."""
    out: dict[str, list[str]] = {}
    for f in files(spark, table):
        out.setdefault(f["month"], []).append(f["file_path"])
    return {m: sorted(p) for m, p in out.items()}
