"""Events reconciliation of a full build by per-file fingerprints (redesign STEP 4).

Replaces the full-volume row-id join of reconcile.id_check for events (about 220 s and 1.2 GB of
spill on history, gate 3) by:
  * raw side, per file: the footer row count in source_files (the schema gate's count), turned into
    the fingerprint of positions 0..n-1 (steps/file_fingerprints.py). No raw re-read.
  * landed side, per file: one narrow aggregate of curated events plus events rejects, grouped by
    (source, month, file). The same aggregate gives the curated rows per month for the balance.
  * exact check, only for files that do not balance: the existing row-id join over those files'
    raw rows (re-read) and their landed rows, so a failure names missing / doubled / orphan rows.
--deep runs the exact join on every file, as before STEP 4 (drills, ADR evidence).
The raw rows per month stay an independent re-read of event_ts (load_events.read_raw_ids): the month
balance must not come from the loader's own numbers.
Result keys: missing, written_twice, no_raw_ancestor (from the exact join; 0 when every file
balances) and files_unbalanced; any non-zero value fails the run (reconcile.fail_if_unbalanced).
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from steps import file_fingerprints as fp
from steps import load_events, reconcile, source_files

ZERO = {"missing": 0, "written_twice": 0, "no_raw_ancestor": 0}


def _registry(spark: SparkSession, ns: str, event_files: dict[str, list[str]]) -> list:
    """source_files rows (file_id, source_file, source, row_count) of the event files this run read."""
    read = {source_files.spark_path(p) for paths in event_files.values() for p in paths}
    sources = list(load_events.SOURCES.values())
    rows = (spark.table(f"{ns}.source_files").where(F.col("source").isin(sources))
            .select("file_id", "source_file", "source", "row_count").collect())
    return [r for r in rows if r.source_file in read]


def _landed(spark: SparkSession, ns: str, files: list[int] | None = None) -> tuple[DataFrame, DataFrame]:
    """(curated, rejected) frames of (source, data_month, file_id, row_index), optionally for some files."""
    curated = spark.table(f"{ns}.events").select(
        F.concat(F.lit("events_"), F.col("platform")).alias("source"),
        F.date_format("event_ts", "yyyy-MM").alias("data_month"), "file_id", "row_index")
    rejected = (spark.table(f"{ns}.rejects").where(F.col("source").isin(list(load_events.SOURCES.values())))
                .select("source", "data_month", "file_id", "row_index"))
    if files is not None:
        curated, rejected = (df.where(F.col("file_id").isin(files)) for df in (curated, rejected))
    return curated, rejected


def exact(spark: SparkSession, ns: str, registry: list, files: list[int]) -> dict[str, int]:
    """The row-id join over some files only: their raw rows re-read, their landed rows by file_id."""
    known = {r.file_id: r for r in registry}
    platform = {s: p for p, s in load_events.SOURCES.items()}
    local = {p: [] for p in load_events.SOURCES}
    for f in files:
        if f in known:
            local[platform[known[f].source]].append(known[f].source_file.removeprefix("file:"))
    curated, rejected = _landed(spark, ns, files)
    paths = source_files.paths(spark, ns)
    landed = (curated.unionByName(rejected).join(F.broadcast(paths), "file_id", "left")
              .select("source_file", F.col("row_index").alias("source_row")))
    if not any(local.values()):     # only unknown files: every landed row is an orphan
        return {**ZERO, "no_raw_ancestor": landed.count()}
    raw_ids = load_events.read_raw_ids(spark, local)
    return reconcile.scoped_id_check(raw_ids, landed, landed)


def full_check(spark: SparkSession, ns: str, event_files: dict[str, list[str]],
               deep: bool = False) -> tuple[dict, dict[str, int]]:
    """(curated rows per (source, month), row-id result) for the events of a full build."""
    registry = _registry(spark, ns, event_files)
    curated, rejected = _landed(spark, ns)
    cur_parts = fp.parts(curated)
    landed = fp.by_file(cur_parts + fp.parts(rejected))
    bad = fp.unbalanced(fp.expected({r.file_id: r.row_count for r in registry}), landed)
    if deep:
        ids = exact(spark, ns, registry, sorted({r.file_id for r in registry} | set(landed)))
    else:
        ids = exact(spark, ns, registry, bad) if bad else dict(ZERO)
    return fp.month_counts(cur_parts), {**ids, "files_unbalanced": len(bad)}
