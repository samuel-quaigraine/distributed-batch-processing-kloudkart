"""Phase 0 environment check: proves the Spark container is usable for measurement.

Run (from the host, README section 4):
    docker compose exec spark spark-submit /home/jovyan/work/jobs/check_environment.py

Checks, each printed as one line so the output can be kept as evidence:
  * effective config values from spark-defaults.conf carry no stray carriage
    return (the mounted file has Windows CRLF line endings);
  * Spark sees the pinned CPU count (local mode sizes its thread pool from it);
  * the Iceberg catalog `lake` loads;
  * a small action runs end to end and returns the known answer.

Exits non-zero if any check fails. Keeps the session open for HOLD_SECONDS so
the live Spark UI on port 4040 can be inspected, then stops it so an event log
is written for the history server.
"""

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common.logs import get_logger  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

CONFIG_KEYS = (
    "spark.master",
    "spark.driver.memory",
    "spark.jars",
    "spark.sql.catalog.lake.warehouse",
    "spark.eventLog.dir",
)
EXPECTED_CORES = 4          # pinned in docker-compose.yml (cpus: 4)
SUM_ROWS = 10_000_000       # sum(0..n-1) = n*(n-1)/2
HOLD_SECONDS = 90           # time to look at http://localhost:4040


def main() -> int:
    log = get_logger("phase0_check_environment")
    spark = SparkSession.builder.appName("phase0_check_environment").getOrCreate()
    conf = spark.sparkContext.getConf()
    failures = []

    for key in CONFIG_KEYS:
        value = conf.get(key, "<unset>")
        ok = value != "<unset>" and "\r" not in value
        log.info(f"config {key} = {value!r} -> {'ok' if ok else 'FAIL'}")
        if not ok:
            failures.append(key)

    cores = spark.sparkContext.defaultParallelism
    log.info(f"defaultParallelism = {cores} (expected {EXPECTED_CORES})")
    if cores != EXPECTED_CORES:
        failures.append("defaultParallelism")

    namespaces = spark.sql("SHOW NAMESPACES IN lake").count()
    log.info(f"lake catalog loaded, namespaces = {namespaces}")

    total = spark.range(SUM_ROWS).selectExpr("sum(id) AS s").first()["s"]
    expected = SUM_ROWS * (SUM_ROWS - 1) // 2
    log.info(f"sum check = {total} (expected {expected})")
    if total != expected:
        failures.append("sum check")

    log.info(f"versions: spark {spark.version}, app id {spark.sparkContext.applicationId}")
    log.info(f"Spark UI open at http://localhost:4040 for {HOLD_SECONDS} s")
    time.sleep(HOLD_SECONDS)
    spark.stop()

    log.info("RESULT: " + ("PASS" if not failures else f"FAIL {failures}"))
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
