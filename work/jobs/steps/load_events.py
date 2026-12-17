"""Load both clickstream platforms into one curated table, {ns}.events.

Reads exactly the files the schema gate checked (never a folder glob), so the rows the
gate counted are the rows read. Each raw row keeps its id as numbers (redesign STEP 1):
file_id (from source_files), row_index (the Parquet row index) and raw_key; the path text is
dropped straight after the read and joined back only for duplicate candidates and rejects.

One shape for both platforms (data_findings.md F-04):
  * event_type: one vocabulary, the old names. Mapped per platform (EVENT_TYPES); a
    name outside its platform's map stops the run before anything is written, so a
    renamed event is caught, not quietly rejected.
  * event_ts: old values have no time zone and are read as UTC (ASSUMPTIONS.md A7).
  * price_pesewas: old price_ghs * 100, rounded (0 old prices have > 2 decimals, A5).
  * customer_id: text, the same type as order_lines (F-09); values are not reformatted.

Each raw row gets exactly one outcome, the first that applies, in this order:
  1. INVALID_VALUE    event_id or event_ts is NULL (0 in the Phase 1 profile; guarded so
                      a NULL id is never grouped as a duplicate)
  2. DUPLICATE_EVENT  a later valid copy of an event_id (F-05). The kept copy is the one with
                      the lowest (source_file, row_index): the first delivered, since the
                      new folders are named ingest_date=YYYY-MM-DD. Copies are identical
                      in every column (profile: same_id_different_content = 0).
  3. OUT_OF_HISTORY   event_ts outside [HISTORY_START, HISTORY_END_EXCLUSIVE) (F-08)
  4. kept             written to {ns}.events
Rules 2 and 3 never meet on this data (repeats are all in February 2026); the order
is fixed so future data gets a predictable reason.

How (redesign STEPs 2-3, 2026-12-17; nothing is cached):
  * the id hashes seen more than once are counted once and stored (stored_repeated); the same pass
    stops the run on an unknown event name, before any write;
  * kept rows: dedupe_events.kept_rows, one shuffle by day that removes duplicates and feeds the
    write (lowest raw_key = lowest (source_file, row_index), file_ids in path order, checked);
  * rejected rows: reject_rows ranks only the rows that can be rejected (tuning fix 2a's candidates,
    NULLs, out of history), with the rule above, so their reason and detail are unchanged;
  * counts: Observations on the two writes.
Rerun-safe: the table is replaced whole and the two sources' rejects are replaced; a
single-month run replaces only that month of both (6.2).
"""

from functools import reduce

from py4j.protocol import Py4JJavaError
from pyspark.errors import PySparkException
from pyspark.sql import Column, DataFrame, Observation, SparkSession, Window
from pyspark.sql import functions as F

import config
import schemas
from common.lake import (ensure_table, reject_frame, replace_all, replace_range, replace_rejects, require_no_shrink,
                         sql_statements)
from steps import change_request, dedupe_events, month_scope, row_identity, source_files

# Raw name -> curated name, per platform (F-04; meaning per ASSUMPTIONS.md A4).
EVENT_TYPES = {
    "old": {"page_view": "page_view", "cart_add": "cart_add", "search": "search",
            "purchase": "purchase", "wishlist": "wishlist"},
    "new": {"view": "page_view", "add_to_cart": "cart_add", "search": "search",
            "purchase": "purchase", "wishlist": "wishlist"},
}
SOURCES = {"old": "events_old", "new": "events_new"}     # rejects.source values
REASONS = ("INVALID_VALUE", "DUPLICATE_EVENT", "OUT_OF_HISTORY")
UNKNOWN_EVENT_MARK = "UNKNOWN_EVENT_TYPE"    # text of the raise_error that stops a run on an unknown name
RAW_SCHEMAS = {"old": schemas.CLICKSTREAM_OLD, "new": schemas.CLICKSTREAM_NEW}


class UnknownEventTypeError(RuntimeError):
    """An event name outside the platform's map. Nothing has been written."""


def _event_ts() -> Column:
    # Old: TIMESTAMP_NTZ; the session time zone is UTC, so the cast keeps the clock time.
    # New: already TIMESTAMP, so the cast changes nothing.
    return F.col("event_ts").cast("timestamp")


def _price_pesewas(platform: str) -> Column:
    if platform == "old":
        return F.round(F.col("price_ghs") * 100).cast("bigint")
    return F.col("price_pesewas")


def present(files: dict[str, list[str]]) -> list[str]:
    """Platforms with at least one file: a month after the switch has no old-platform folder, and
    Spark given no path warns 'All paths were ignored'. Stops if neither platform has a file."""
    platforms = [p for p in ("old", "new") if files.get(p)]
    if not platforms:
        raise ValueError("no clickstream file to read")
    return platforms


def read_platform(spark: SparkSession, files: list[str], platform: str) -> DataFrame:
    """Raw rows of one platform in the curated shape, plus _price_raw for the payload."""
    # A name missing from the map gives NULL (checked on Spark 4.1.2 with ANSI on), which
    # stored_repeated turns into a stop before any write.
    mapping = F.create_map(*[F.lit(x) for pair in EVENT_TYPES[platform].items() for x in pair])
    raw = spark.read.schema(RAW_SCHEMAS[platform]).parquet(*files)
    price_raw = "price_ghs" if platform == "old" else "price_pesewas"
    app_version = F.col("app_version") if platform == "new" else F.lit(None).cast("string")
    return raw.select(
        "event_id", "session_id", F.col("customer_id").cast("string").alias("customer_id"),
        "product_id", mapping[F.col("event_type")].alias("event_type"),
        F.col("event_type").alias("event_type_raw"), _event_ts().alias("event_ts"),
        _price_pesewas(platform).alias("price_pesewas"), "device", "city", "referrer",
        "order_id", app_version.alias("app_version"), F.lit(platform).alias("platform"),
        F.col("_metadata.file_path").alias("source_file"),
        F.col("_metadata.row_index").alias("source_row"),
        F.col(price_raw).cast("string").alias("_price_raw"))


def repeated_hashes(events: DataFrame, id_hash: Column | None = None) -> DataFrame:
    """(_h): every id hash seen more than once among valid rows (event_id and event_ts not NULL).

    Redesign STEP 2: load_events computes this once and stores it with localCheckpoint, so the
    aggregation over all 107.9M ids runs once; before, the plan ran it twice (final series stages 29
    and 30, each spilling 1,931 MB). About 0.4% of ids repeat, so the result is small (P3: 429,495).
    It also reads every row's event_type: a name outside the platform's map (NULL after mapping) makes
    the job fail with UNKNOWN_EVENT_MARK (raise_error, built in), so stored_repeated stops the run
    before anything is written (STEP 3: this replaces a separate scan, require_known_event_types).
    """
    valid = F.col("event_id").isNotNull() & F.col("event_ts").isNotNull()
    h = F.xxhash64("event_id") if id_hash is None else id_hash
    unknown = F.raise_error(F.concat(F.lit(f"{UNKNOWN_EVENT_MARK} platform "), F.col("platform"),
                                     F.lit(" name "), F.coalesce("event_type_raw", F.lit("NULL"))))
    checked = F.when(F.col("event_type").isNull(), unknown).when(valid, h)
    return (events.select(checked.alias("_h")).where(F.col("_h").isNotNull())
            .groupBy("_h").count().where(F.col("count") > 1).select("_h"))


def stored_repeated(events: DataFrame) -> DataFrame:
    """repeated_hashes computed now and kept (localCheckpoint); UnknownEventTypeError on an unknown name."""
    try:
        return repeated_hashes(events).localCheckpoint(eager=True)
    except (PySparkException, Py4JJavaError) as err:
        if UNKNOWN_EVENT_MARK in str(err):
            found = str(err).split(UNKNOWN_EVENT_MARK, 1)[1].splitlines()[0][:200]
            raise UnknownEventTypeError(f"event name outside the mapping:{found}; extend EVENT_TYPES after "
                                        f"checking its meaning. Nothing written.") from err
        raise


def classify(events: DataFrame, paths: DataFrame, id_hash: Column | None = None,
             repeated: DataFrame | None = None) -> DataFrame:
    """Add _reason (NULL = kept), _detail and data_month; see the module docstring.

    events carry file_id/row_index (row_identity.identify); paths is (file_id, source_file). Only the
    candidates get their path back, to rank by (source_file, row_index), the rule used before STEP 1
    (probe P3: 0 differences), whatever order file_ids were assigned in.

    Only rows whose id hash is seen more than once among valid rows are ranked (tuning fix 2a): equal
    ids have equal hashes, so every copy of a repeated id is ranked with all its copies; a hash shared
    by different ids only adds candidates, and the window still compares the real event_id. All other
    rows are copy 1 without a sort. id_hash: default xxhash64(event_id); tests pass a colliding one.
    repeated: repeated_hashes(events, id_hash), already computed (STEP 2); computed here if None. Known limit: the repeated hashes are broadcast; at 0.4%
    repeats that is small, but a bulk re-delivery (say half a month repeated) could exhaust memory
    and fail the run loudly, never give a wrong answer (code review 2026-12-16).
    """
    # Rank only valid rows: an invalid copy must never rank first and turn the valid
    # copy into a "duplicate" of a rejected row (review finding, 2026-12-15).
    first = Window.partitionBy("event_id", "_invalid").orderBy("source_file", "row_index")
    in_history = ((F.col("event_ts") >= F.lit(config.HISTORY_START).cast("timestamp"))
                  & (F.col("event_ts") < F.lit(config.HISTORY_END_EXCLUSIVE).cast("timestamp")))
    invalid = F.col("_invalid")
    base = (events.withColumn("_invalid", F.col("event_id").isNull() | F.col("event_ts").isNull())
            .withColumn("_h", F.when(~invalid, F.xxhash64("event_id") if id_hash is None else id_hash)))
    if repeated is None:
        repeated = repeated_hashes(events, id_hash)
    tagged = base.join(F.broadcast(repeated.withColumn("_cand", F.lit(True))), "_h", "left")
    ranked = (tagged.where(F.col("_cand")).join(F.broadcast(paths), "file_id", "left")
              .withColumn("_copy", F.row_number().over(first))
              .withColumn("_kept_at", F.concat_ws(":", F.first("source_file").over(first),
                                                  F.first("row_index").over(first).cast("string")))
              .drop("source_file"))
    single = (tagged.where(F.col("_cand").isNull())
              .withColumn("_copy", F.lit(1)).withColumn("_kept_at", F.lit(None).cast("string")))
    return (ranked.unionByName(single).drop("_h", "_cand")
            .withColumn("_reason", F.when(invalid, "INVALID_VALUE")
                        .when(F.col("_copy") > 1, "DUPLICATE_EVENT")
                        .when(~in_history, "OUT_OF_HISTORY"))
            .withColumn("_detail", F.when(F.col("_reason") == "INVALID_VALUE",
                                          F.lit("event_id or event_ts is NULL"))
                        .when(F.col("_reason") == "DUPLICATE_EVENT",
                              F.concat(F.lit("repeat of the copy kept at "), F.col("_kept_at")))
                        .when(F.col("_reason") == "OUT_OF_HISTORY",
                              F.concat(F.lit("event_ts "), F.col("event_ts").cast("string"),
                                       F.lit(" outside the history"))))
            .drop("_kept_at")
            .withColumn("data_month", F.date_format("event_ts", "yyyy-MM")))


def _rejects(classified: DataFrame, run_id: str, paths: DataFrame) -> DataFrame:
    """Rejected rows, with their path joined back; payload = raw field names and values (customer_id and price as text)."""
    raw_fields = F.struct(
        "event_id", "session_id", "customer_id", "product_id",
        F.col("event_type_raw").alias("event_type"), "event_ts",
        F.when(F.col("platform") == "old", F.col("_price_raw")).alias("price_ghs"),
        F.when(F.col("platform") == "new", F.col("_price_raw")).alias("price_pesewas"),
        "device", "city", "referrer", "order_id", "app_version")
    bad = row_identity.with_paths(classified.where(F.col("_reason").isNotNull()), paths)
    return reject_frame(bad, F.concat(F.lit("events_"), F.col("platform")), F.col("_reason"),
                        F.col("_detail"), F.col("data_month"), run_id,
                        payload=F.to_json(raw_fields))


def reject_rows(events: DataFrame, paths: DataFrame, repeated: DataFrame, month: str | None) -> DataFrame:
    """Rejected raw rows, classified by the rule before STEP 3, reading only rows that can be rejected.

    A row can be rejected only if its id or time is NULL, it is outside the history, or its id hash is
    repeated (all copies of a repeated id share the hash, so every copy is present to rank). classify on
    that small set gives each row the reason the full classification gave it.
    """
    maybe = (events.withColumn("_h", F.xxhash64("event_id"))
             .join(F.broadcast(repeated.withColumn("_r", F.lit(True))), "_h", "left")
             .where(F.coalesce("_r", F.lit(False)) | F.col("event_id").isNull() | F.col("event_ts").isNull()
                    | ~dedupe_events.in_history())
             .drop("_h", "_r"))
    rejected = classify(maybe, paths, repeated=repeated).where(F.col("_reason").isNotNull())
    return rejected.where(F.col("data_month") == month) if month else rejected


def _observed_counts(kept: Observation, rejected: Observation) -> dict:
    """{'events_old.kept': n, 'events_new.DUPLICATE_EVENT': n, ...}, outcomes with 0 rows left out."""
    values = {**kept.get, **rejected.get}
    return {f"{SOURCES[k.split('|')[0]]}.{k.split('|')[1]}": v for k, v in values.items() if v}


def load_events(spark: SparkSession, files: dict[str, list[str]], ns: str, run_id: str,
                month: str | None = None, allow_shrink: bool = False) -> dict:
    """files: {'old': [...], 'new': [...]} from the gate. Returns counts per source.

    month (single-month reprocess, 6.2-6.3): files is the month's read set; only rows of that month are
    kept and written, replacing the month's events and its events rejects. Counts are for the month only.
    Redesign STEP 3: nothing is cached. Before any write: file_ids in path order, unknown names (both stop
    the run). Then two passes over the raw rows: the kept rows (one shuffle, by day) and the rows that can
    be rejected (a small filtered set). Counts come from Observations on those two writes, no extra action.
    """
    source_files.require_path_order(spark, ns, list(SOURCES.values()))
    paths = source_files.paths(spark, ns)
    raw = reduce(DataFrame.unionByName, [read_platform(spark, files[p], p) for p in present(files)])
    events = row_identity.identify(raw, source_files.ids(spark, ns))
    repeated = stored_repeated(events)                                 # STEP 2; stops on unknown names
    table = ensure_table(spark, ns, "events")
    change_request.partition_events_by_day(spark, ns)                  # Phase 5, decision 5.4
    row_identity.migrate_events(spark, ns, full_rebuild=month is None)  # redesign STEP 1
    for body in sql_statements("events_write_layout", ns):            # redesign STEP 3
        spark.sql(body)
    scope = events
    if month:                                  # a range on event_ts, [first day, first day of next month)
        start, end = month_scope.bounds(month)
        scope = events.where((F.col("event_ts") >= F.lit(start)) & (F.col("event_ts") < F.lit(end)))
    kept_obs, rejected_obs = Observation("events_kept"), Observation("events_rejected")
    kept = (dedupe_events.kept_rows(scope).withColumn("loaded_run_id", F.lit(run_id))
            .observe(kept_obs, *[F.sum(F.when(F.col("platform") == p, 1).otherwise(0)).alias(f"{p}|kept")
                                 for p in SOURCES]))
    rejected = reject_rows(events, paths, repeated, month).observe(rejected_obs, *[
        F.sum(F.when((F.col("platform") == p) & (F.col("_reason") == r), 1).otherwise(0)).alias(f"{p}|{r}")
        for p in SOURCES for r in REASONS])
    if month:
        require_no_shrink(spark, table, "event_ts", *month_scope.bounds(month), kept.count(), allow_shrink)
        replace_range(kept.select(*spark.table(table).columns), table, "event_ts", *month_scope.bounds(month))
    else:
        replace_all(kept.select(*spark.table(table).columns), table)
    replace_rejects(spark, ns, list(SOURCES.values()), _rejects(rejected, run_id, paths), month)
    return _observed_counts(kept_obs, rejected_obs)


def read_raw_ids(spark: SparkSession, files: dict[str, list[str]]) -> DataFrame:
    """Independent re-read for reconciliation: (source, source_file, source_row, data_month).

    Reads only event_ts plus file metadata, and none of the loader's classification,
    so the per-month raw counts do not come from the rows the loader produced.
    """
    frames = [spark.read.schema(RAW_SCHEMAS[p]).parquet(*files[p]).select(
        F.lit(SOURCES[p]).alias("source"), F.col("_metadata.file_path").alias("source_file"),
        F.col("_metadata.row_index").alias("source_row"),
        F.date_format(_event_ts(), "yyyy-MM").alias("data_month")) for p in present(files)]
    return reduce(DataFrame.unionByName, frames)


def curated_ids(spark: SparkSession, ns: str, rows: Column | None = None) -> DataFrame:
    """Row ids of curated events; `rows` filters the table before the select, so it can prune files."""
    table = spark.table(f"{ns}.events")
    if rows is not None:
        table = table.where(rows)
    ids = table.select(F.concat(F.lit("events_"), F.col("platform")).alias("source"), "file_id",
                       "row_index", F.date_format("event_ts", "yyyy-MM").alias("data_month"))
    return row_identity.with_paths(ids, source_files.paths(spark, ns))


def files_by_platform(checked: list) -> dict[str, list[str]]:
    """Gate results -> {'old': [paths], 'new': [paths]}, sorted for a stable read order."""
    by_source = {s: sorted(c.path for c in checked if c.source == s) for s in SOURCES.values()}
    return {p: by_source[s] for p, s in SOURCES.items()}

