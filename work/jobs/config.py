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
# Redesign read split (2026-12-17, the student's change): the raw read stage has 303 tasks with a median of
# 0.3 s and a slowest of 19.2 s (gate 1 run 2, stage 31). Smaller splits cut large files into more tasks;
# a lower open cost packs more small files into one task. Spark defaults: 128 MB and 4 MB (Spark 4.1.2
# configuration docs). Measured as one change against gate 1 (evidence/gate2_rebuild_history_run1*).
READ_SPLIT_MAX_BYTES = "16m"
READ_FILE_OPEN_COST_BYTES = "1m"
# Shuffle partitions: 64 instead of Spark's 200 (adopted 2026-12-18, PHASES 7.p10). Measured as one change
# with --conf, same commit, alternating pairs, 4 CPU / 6 GB: dev full rebuild 225 s against 255 s (3 of 3
# pairs), history month 2026-03 255.5 s against 281.5 s (2 of 2), all runs reconciled
# (runtime_report.md, "Shuffle partitions and adaptive execution"). Adaptive execution stays on (Spark's
# default): turning it off cost 34 s on dev.
SHUFFLE_PARTITIONS = "64"


# Curated tables per generated copy, so a dev build never touches the real history.
CATALOG = "lake"
# scale_3.0x: the history three times over, built by tools/replicate_history.py (PHASES.md item 4,
# the 3x measurement); its own namespace, so a 3x build never touches lake.kk.
# drill2: drill 2 (a changed column in a new export, Phase 6). Its folder mirrors dev (links to the
# dev exports, never copies or changes them) plus one new export; it targets kk_dev on purpose, so the
# drill shows the gate stopping a real nightly rebuild of existing tables before any write.
NAMESPACES = {"dev": "kk_dev", "history": "kk", "scale_3.0x": "kk_3x", "drill2": "kk_dev"}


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
             .config("spark.sql.files.maxPartitionBytes", READ_SPLIT_MAX_BYTES)
             .config("spark.sql.files.openCostInBytes", READ_FILE_OPEN_COST_BYTES)
             .config("spark.sql.shuffle.partitions", SHUFFLE_PARTITIONS)
             .getOrCreate())
    # Spark's INFO chatter buries the job's own log lines; the event log (history
    # server) keeps the full stage detail regardless of this level.
    spark.sparkContext.setLogLevel("WARN")
    return spark
