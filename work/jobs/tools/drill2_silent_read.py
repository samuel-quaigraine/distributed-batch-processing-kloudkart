"""Drill 2, the counterfactual (read only): what the changed export gives if read without the gate.

    spark-submit /home/jovyan/work/jobs/tools/drill2_silent_read.py

Reads the drill's new export with the production schema (schemas.ORDERS_V2, explicit, by column
name), exactly as the order-lines step would, and compares it with the export it re-delivers.
Spark raises no error: a column the file does not have comes back NULL. Logs the rows read, how many
discounts came back NULL, the discount total that would vanish, and the promotion lines among them.
Writes nothing. Edge case: run drill2_make_export.py first, or both paths are missing and it fails.
"""

import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))   # work/jobs

import config  # noqa: E402
import schemas  # noqa: E402
from common.logs import get_logger  # noqa: E402
from drill2_make_export import NEW_EXPORT, SOURCE_EXPORT  # noqa: E402

log = get_logger("drill2_silent_read")


def summary(df):
    return df.agg(F.count("*").alias("rows"),
                  F.sum(F.col("discount_ghs").isNull().cast("int")).alias("discount_null"),
                  F.sum("discount_ghs").alias("discount_ghs"),
                  F.sum(F.col("promo_code").isNotNull().cast("int")).alias("promo_lines"),
                  F.sum(F.when(F.col("promo_code").isNotNull(), F.col("discount_ghs"))).alias("promo_discount_ghs"),
                  ).first().asDict()


def main() -> None:
    spark = config.spark_session("drill2_silent_read")
    new = spark.read.schema(schemas.ORDERS_V2).parquet(str(config.dataset_dir("drill2") / NEW_EXPORT))
    old = spark.read.schema(schemas.ORDERS_V2).parquet(str(config.dataset_dir("dev") / SOURCE_EXPORT))
    s_new, s_old = summary(new), summary(old)
    log.info("source export %s (production schema): %s", SOURCE_EXPORT, s_old)
    log.info("changed export %s (production schema, no gate): %s", NEW_EXPORT, s_new)
    log.info("silent result: %s of %s discounts read as NULL; GHS %s of discount would vanish, "
             "GHS %s of it on %s promotion lines", s_new["discount_null"], s_new["rows"],
             s_old["discount_ghs"], s_old["promo_discount_ghs"], s_old["promo_lines"])
    spark.stop()


if __name__ == "__main__":
    main()
