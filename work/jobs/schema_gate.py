"""schema_gate.py: check every raw file against its contract before anything is read.

Every file the generator writes (or anyone drops beside it) must match exactly one
contract: a path pattern plus the explicit schema in schemas.py (Parquet: column names
and types from the footer; CSV: the header line). Any file that doesn't stops the
whole run before a single row is written, naming the file and what differs. That is
the drill-2 rule: a changed export is refused loudly, never read with wrong meaning.

Contracts (from the profiling inventory, work/reports/inventory_*.json):
  clickstream/year=*/month=*/      CLICKSTREAM_OLD   (old platform, to 2025-07-12)
  clickstream/ingest_date=*/       CLICKSTREAM_NEW   (new platform, from 2025-07-13)
  orders/export_date<=2025-07-02/  ORDERS_V1         (customer_id BIGINT)
  orders/export_date>=2025-08-02/  ORDERS_V2         (customer_id STRING)
  reference/products.parquet       PRODUCTS
  reference/promotions.csv         PROMOTIONS_COLUMNS header
  corrections/finance_corrections.csv  CORRECTIONS_COLUMNS header

Hidden paths (a part starting with '.' or '_', e.g. Jupyter's .ipynb_checkpoints)
are not exports: they are skipped and listed in the manifest, never read.
Nullability is not compared: the exports declare every column nullable.
"""

import re
from dataclasses import dataclass
from pathlib import Path

import pyarrow.parquet as pq
from pyspark.sql.types import (DataType, DateType, DecimalType, DoubleType, IntegerType,
                               LongType, StringType, StructType, TimestampNTZType, TimestampType)

import schemas

ORDERS_V2_FROM = "2025-08-02"   # first export with customer_id as STRING (schemas.py)


class SchemaGateError(RuntimeError):
    """Raised when any raw file does not match its contract. Nothing has been written.

    Carries what the gate found (problems, the files that did pass, hidden paths skipped), so the
    caller can write a report of the failure (build_history.write_failed_gate_report).
    """

    def __init__(self, message: str, problems: list[str] = (), checked: list = (), skipped: list[str] = ()):
        super().__init__(message)
        self.problems, self.checked, self.skipped = list(problems), list(checked), list(skipped)


@dataclass(frozen=True)
class Checked:
    source: str        # events_old | events_new | order_lines | products | promotions | corrections
    path: str          # absolute local path; Spark's _metadata.file_path reports it as file:<path>
    contract: str      # name of the schema it matched
    rows: int          # data rows: Parquet footer count, or CSV lines minus the header


def arrow_name(dtype: DataType) -> str:
    """The pyarrow type name a Parquet footer reports for a Spark type."""
    if isinstance(dtype, DecimalType):
        return f"decimal128({dtype.precision}, {dtype.scale})"
    names = {StringType: "string", IntegerType: "int32", LongType: "int64",
             DoubleType: "double", DateType: "date32[day]",
             TimestampNTZType: "timestamp[us]", TimestampType: "timestamp[us, tz=UTC]"}
    for spark_type, name in names.items():
        if isinstance(dtype, spark_type):
            return name
    raise TypeError(f"no Parquet mapping for {dtype}")


def expected_columns(schema: StructType) -> list[str]:
    return [f"{f.name}:{arrow_name(f.dataType)}" for f in schema.fields]


def parquet_contract(rel: str) -> tuple[str, str, StructType] | None:
    """(source, contract name, schema) for a Parquet path relative to the dataset."""
    if re.fullmatch(r"clickstream/year=\d{4}/month=\d{2}/[^/]+\.parquet", rel):
        return "events_old", "CLICKSTREAM_OLD", schemas.CLICKSTREAM_OLD
    if re.fullmatch(r"clickstream/ingest_date=\d{4}-\d{2}-\d{2}/[^/]+\.parquet", rel):
        return "events_new", "CLICKSTREAM_NEW", schemas.CLICKSTREAM_NEW
    found = re.fullmatch(r"orders/export_date=(\d{4}-\d{2}-\d{2})/[^/]+\.parquet", rel)
    if found:
        if found.group(1) >= ORDERS_V2_FROM:
            return "order_lines", "ORDERS_V2", schemas.ORDERS_V2
        return "order_lines", "ORDERS_V1", schemas.ORDERS_V1
    if rel == "reference/products.parquet":
        return "products", "PRODUCTS", schemas.PRODUCTS
    return None


CSV_CONTRACTS = {"reference/promotions.csv": ("promotions", schemas.PROMOTIONS_COLUMNS),
                 "corrections/finance_corrections.csv": ("corrections", schemas.CORRECTIONS_COLUMNS)}


def check_parquet(path: Path, rel: str) -> tuple[Checked | None, str | None]:
    contract = parquet_contract(rel)
    if contract is None:
        return None, f"{rel}: no contract covers this path"
    source, name, schema = contract
    meta = pq.read_metadata(path)
    found = [f"{f.name}:{f.type}" for f in meta.schema.to_arrow_schema()]
    want = expected_columns(schema)
    if found != want:
        missing = [c for c in want if c not in found]
        extra = [c for c in found if c not in want]
        return None, f"{rel}: does not match {name}; missing {missing}, unexpected {extra}"
    return Checked(source, str(path), name, meta.num_rows), None


def check_csv(path: Path, rel: str) -> tuple[Checked | None, str | None]:
    if rel not in CSV_CONTRACTS:
        return None, f"{rel}: no contract covers this path"
    source, columns = CSV_CONTRACTS[rel]
    with path.open(encoding="utf-8", newline="") as fh:
        header = fh.readline().rstrip("\r\n").split(",")
        rows = sum(1 for line in fh if line.strip())
    if header != list(columns):
        return None, f"{rel}: header {header} does not match {list(columns)}"
    return Checked(source, str(path), "header:" + ",".join(columns), rows), None


def run_gate(dataset_dir: Path, include=None) -> tuple[list[Checked], list[str]]:
    """Check every file under dataset_dir. Returns (checked files, skipped hidden paths).

    include: optional predicate on the relative path; files it rejects are out of this run's
    scope (a single-month reprocess, steps/month_scope.in_read_set) and neither checked nor read.
    Raises SchemaGateError listing every problem if any file fails its contract.
    """
    checked, skipped, problems = [], [], []
    for path in sorted(p for p in dataset_dir.rglob("*") if p.is_file()):
        rel = path.relative_to(dataset_dir).as_posix()
        if any(part.startswith((".", "_")) for part in rel.split("/")):
            skipped.append(rel)
            continue
        if include is not None and not include(rel):
            continue
        checker = check_parquet if path.suffix == ".parquet" else check_csv
        result, problem = checker(path, rel)
        if problem:
            problems.append(problem)
        else:
            checked.append(result)
    if problems:
        shown = "\n  ".join(problems[:20])
        raise SchemaGateError(f"{len(problems)} raw file(s) failed the schema gate; nothing was "
                              f"written. First {min(len(problems), 20)}:\n  {shown}",
                              problems=problems, checked=checked, skipped=skipped)
    return checked, skipped
