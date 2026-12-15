"""One place for paths and the Spark session used by every Kloud Kart job.

The container's spark-defaults.conf already sets the Iceberg catalog `lake`,
driver memory and event logging. Settings here are the ones the lab leaves to
our code. Performance settings are added per job when they are measured
(Phase 4), never silently here.
"""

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


def dataset_dir(dataset: str) -> Path:
    """Folder of one generated copy: 'dev' (--scale 0.02) or 'history' (full)."""
    if dataset not in ("dev", "history"):
        raise ValueError(f"unknown dataset {dataset!r}; expected 'dev' or 'history'")
    return DATA_ROOT / dataset


def spark_session(app_name: str) -> SparkSession:
    return (SparkSession.builder.appName(app_name)
            .config("spark.sql.session.timeZone", SESSION_TIME_ZONE)
            .getOrCreate())
