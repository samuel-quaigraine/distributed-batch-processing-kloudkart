"""Explicit schemas for every raw source, one per source and platform version.

Discovered from the Parquet footers during profiling (work/reports/inventory_*.json)
and written out here so no production read ever infers or merges a schema.

Surprising choices, each tied to a profiling result:
  * Two clickstream schemas: the storefront platform moved in July 2025.
    Old (`year=/month=` folders): event_ts has no time zone (TIMESTAMP_NTZ) and
    price is `price_ghs` DOUBLE. New (`ingest_date=` folders): event_ts is UTC
    (TIMESTAMP) and price is `price_pesewas` BIGINT, plus `app_version`.
  * Two order schemas: `customer_id` is BIGINT up to the 2025-07-02 export and
    STRING from the 2025-08-02 export. Everything else is identical.
  * CSVs are read as all-string first (CSV_*_RAW) so a malformed value is seen,
    not silently turned into NULL by a typed read; typed versions follow.
"""

from pyspark.sql.types import (DateType, DecimalType, DoubleType, IntegerType, LongType,
                               StringType, StructField, StructType, TimestampNTZType,
                               TimestampType)

MONEY = DecimalType(12, 2)   # matches the exports' decimal128(12, 2)


def _fields(*specs) -> StructType:
    return StructType([StructField(name, dtype, True) for name, dtype in specs])


_EVENT_COMMON_HEAD = (("event_id", StringType()), ("session_id", StringType()),
                      ("customer_id", LongType()), ("product_id", IntegerType()),
                      ("event_type", StringType()))
_EVENT_COMMON_TAIL = (("device", StringType()), ("city", StringType()),
                      ("referrer", StringType()), ("order_id", StringType()))

CLICKSTREAM_OLD = _fields(*_EVENT_COMMON_HEAD,
                          ("event_ts", TimestampNTZType()), ("price_ghs", DoubleType()),
                          *_EVENT_COMMON_TAIL)

CLICKSTREAM_NEW = _fields(*_EVENT_COMMON_HEAD,
                          ("event_ts", TimestampType()), ("price_pesewas", LongType()),
                          *_EVENT_COMMON_TAIL, ("app_version", StringType()))


def _order_schema(customer_id_type) -> StructType:
    return _fields(("order_id", StringType()), ("line_no", IntegerType()),
                   ("customer_id", customer_id_type), ("product_id", IntegerType()),
                   ("quantity", IntegerType()), ("unit_price_ghs", MONEY),
                   ("discount_ghs", MONEY), ("promo_code", StringType()),
                   ("order_ts", TimestampNTZType()), ("channel", StringType()),
                   ("city", StringType()), ("status", StringType()),
                   ("exported_at", TimestampNTZType()))


ORDERS_V1 = _order_schema(LongType())     # exports 2024-11-02 .. 2025-07-02
ORDERS_V2 = _order_schema(StringType())   # exports 2025-08-02 onwards

PRODUCTS = _fields(("product_id", IntegerType()), ("product_name", StringType()),
                   ("category", StringType()), ("subcategory", StringType()),
                   ("brand", StringType()), ("list_price_ghs", MONEY),
                   ("launched_on", DateType()))

PROMOTIONS_COLUMNS = ("promo_code", "promo_name", "category", "hero_product_id",
                      "discount_pct", "starts_at_local", "ends_at_local")
CORRECTIONS_COLUMNS = ("order_id", "line_no", "correct_discount_ghs", "reason", "raised_on")

PROMOTIONS_RAW = _fields(*((c, StringType()) for c in PROMOTIONS_COLUMNS))
CORRECTIONS_RAW = _fields(*((c, StringType()) for c in CORRECTIONS_COLUMNS))
