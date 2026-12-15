"""Profiling readers: every raw source read with its explicit schema from schemas.py.

Each DataFrame carries `source_file` (from Spark's hidden _metadata column) so
any finding can be traced to the file that produced it. recursiveFileLookup is
on so Spark does not try to discover partition columns from folder names (the
two clickstream layouts conflict).

Read only.
"""

import sys
from pathlib import Path

import pyarrow.parquet as pq
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))   # work/jobs
import schemas  # noqa: E402

PLATFORM_GLOBS = {"old": "clickstream/year=*/month=*/*.parquet",
                  "new": "clickstream/ingest_date=*/*.parquet"}


def _parquet(spark: SparkSession, schema, paths) -> DataFrame:
    return (spark.read.schema(schema).option("recursiveFileLookup", "true")
            .parquet(*[str(p) for p in paths])
            .withColumn("source_file", F.col("_metadata.file_path")))


def clickstream(spark: SparkSession, root: Path, platform: str) -> DataFrame:
    schema = schemas.CLICKSTREAM_OLD if platform == "old" else schemas.CLICKSTREAM_NEW
    return _parquet(spark, schema, sorted(root.glob(PLATFORM_GLOBS[platform])))


def orders(spark: SparkSession, root: Path) -> DataFrame:
    """Union of both order schema versions, customer_id as string.

    Files are grouped by the physical type of customer_id in their footer
    (discovery is allowed while profiling; the pipeline's schema gate does the
    same check against the contract).
    """
    groups = {"int64": [], "string": []}
    for path in sorted(root.glob("orders/export_date=*/*.parquet")):
        kind = str(pq.read_schema(path).field("customer_id").type)
        if kind not in groups:
            raise ValueError(f"{path}: unexpected customer_id type {kind}")
        groups[kind].append(path)
    v1 = _parquet(spark, schemas.ORDERS_V1, groups["int64"]).withColumn(
        "customer_id", F.col("customer_id").cast("string")).withColumn("schema_version", F.lit(1))
    v2 = _parquet(spark, schemas.ORDERS_V2, groups["string"]).withColumn("schema_version", F.lit(2))
    return v1.unionByName(v2).withColumn(
        "export_date", F.regexp_extract("source_file", r"export_date=(\d{4}-\d{2}-\d{2})", 1))


def products(spark: SparkSession, root: Path) -> DataFrame:
    return _parquet(spark, schemas.PRODUCTS, [root / "reference/products.parquet"])


def _csv(spark: SparkSession, schema, path: Path) -> DataFrame:
    return (spark.read.schema(schema).option("header", "true").option("mode", "FAILFAST")
            .csv(str(path)).withColumn("source_file", F.col("_metadata.file_path")))


def promotions(spark: SparkSession, root: Path) -> DataFrame:
    return _csv(spark, schemas.PROMOTIONS_RAW, root / "reference/promotions.csv")


def corrections(spark: SparkSession, root: Path) -> DataFrame:
    return _csv(spark, schemas.CORRECTIONS_RAW, root / "corrections/finance_corrections.csv")
