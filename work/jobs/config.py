"""One place for paths and the Spark session used by every Kloud Kart job.

The container's spark-defaults.conf already sets the Iceberg catalog `lake`,
driver memory and event logging. Settings here are the ones the lab leaves to
our code. Performance settings are added per job when they are measured
(Phase 4), never silently here.
"""

import time
from datetime import datetime
from pathlib import Path

from pyspark.sql import SparkSession

DATA_ROOT = Path("/home/jovyan/data")            # raw exports (read only, chmod a-w)
WORK_ROOT = Path("/home/jovyan/work")
REPORT_DIR = WORK_ROOT / "reports"

# History window from the brief: 2024-10-01 to 2026-09-30 inclusive (730 days).
HISTORY_START = "2024-10-01"
HISTORY_END_EXCLUSIVE = "2026-10-01"

# Session time zone pinned to UTC so TIMESTAMP values print and group the same
# way for everyone, whatever the container's local zone is.
SESSION_TIME_ZONE = "UTC"
# Tuning fix 3 (PHASES.md 4.d4): list raw file paths on the driver instead of in a Spark job with one
# task per path (Spark's default threshold is 32 paths; Spark 4.1.2 configuration docs). Must stay above
# every dataset's event path count: dev 9,198, history 9,229, scale_3.0x 27,687 (schema gate reports,
# 2026-12-16). work/tests/check_read_lists_on_driver.py fails if a dataset outgrows it.
LIST_ON_DRIVER_MAX_PATHS = 100_000


# Curated tables per generated copy, so a dev build never touches the real history.
CATALOG = "lake"
# scale_3.0x: the history three times over, built by tools/replicate_history.py (PHASES.md item 4,
# the 3x measurement); its own namespace, so a 3x build never touches lake.kk.
NAMESPACES = {"dev": "kk_dev", "history": "kk", "scale_3.0x": "kk_3x"}


def namespace(dataset: str) -> str:
    """Fully qualified Iceberg namespace for a dataset, e.g. 'lake.kk'."""
    dataset_dir(dataset)                      # same validation, same error
    return f"{CATALOG}.{NAMESPACES[dataset]}"


def dataset_dir(dataset: str) -> Path:
    """Folder of one copy: 'dev' (--scale 0.02), 'history' (full) or 'scale_3.0x' (history x3)."""
    if dataset not in NAMESPACES:
        raise ValueError(f"unknown dataset {dataset!r}; expected one of {sorted(NAMESPACES)}")
    return DATA_ROOT / dataset


class TimeZoneError(RuntimeError):
    """The Python process is not on UTC, so dates collected from Spark would shift."""


def require_utc_process() -> None:
    """collect() and createDataFrame convert TIMESTAMPs through the Python process's local zone;
    the Spark session uses SESSION_TIME_ZONE. Both must be UTC (step-5 review, R3)."""
    offset = datetime.now().astimezone().utcoffset()
    if offset is None or offset.total_seconds() != 0:
        raise TimeZoneError(f"Python local time is UTC{offset} ({time.tzname}); set TZ=UTC in the container")


def spark_session(app_name: str) -> SparkSession:
    require_utc_process()
    spark = (SparkSession.builder.appName(app_name)
             .config("spark.sql.session.timeZone", SESSION_TIME_ZONE)
             .config("spark.sql.sources.parallelPartitionDiscovery.threshold", str(LIST_ON_DRIVER_MAX_PATHS))
             .getOrCreate())
    # Spark's INFO chatter buries the job's own log lines; the event log (history
    # server) keeps the full stage detail regardless of this level.
    spark.sparkContext.setLogLevel("WARN")
    return spark
