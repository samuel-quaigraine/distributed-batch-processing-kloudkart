"""maintain_tables.py: Iceberg maintenance of every curated table, with its effect recorded (step 7).

    spark-submit /home/jovyan/work/jobs/maintain_tables.py --dataset dev --dry-run   # read only
    spark-submit /home/jovyan/work/jobs/maintain_tables.py --dataset history

Per table, in this order (each an Iceberg Spark procedure, Iceberg 1.11.0):
  1 rewrite_data_files  compact small files (bin-pack; a group needs >= COMPACT_MIN_INPUT_FILES files)
  2 rewrite_manifests   merge small manifests, so planning reads fewer files
  3 expire_snapshots    keep the last KEEP_SNAPSHOTS snapshots of main; snapshots a tag points to
                        are kept too (before_corrections must keep working, decision 4.1)
  4 remove_orphan_files delete files no snapshot references, older than ORPHAN_AGE
Settings approved by the student (2026-12-16): KEEP_SNAPSHOTS = 5, enough to roll back a bad
month run (runbooks/recovery.md); ORPHAN_AGE = 24 hours. The student first chose 1 hour; Iceberg's
remove_orphan_files refuses anything under 24 hours (a write in progress has files no snapshot
references yet), and the student chose to keep that guard rather than bypass it with the Java
action API. So files left today are deleted by a run at least a day later; until then they are
counted as unreferenced_files.

Effect, per table, before and after: snapshots, current data files and bytes, data files and bytes
referenced by any snapshot, manifests, files and bytes on disk under the table folder, and
unreferenced_files: files on disk that no snapshot, manifest or metadata-log entry names (orphan
candidates of any age; version-hint.text and hidden '.crc' checksum files excluded).
Safety, per table, fails the run if broken: rows and a hash of every column, of the current table
and of every tag, are equal before and after (maintenance must never change data).
--dry-run: states only, plus the orphan candidates (remove_orphan_files dry_run); nothing changes.
Writes: work/reports/maintenance_<dataset>.json (overwritten), log work/logs/maintain_tables.log.
"""

import argparse
import json
import os
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import config
from common.logs import get_logger, step

log = get_logger("maintain_tables")
KEEP_SNAPSHOTS = 5
ORPHAN_AGE = timedelta(hours=24)
COMPACT_MIN_INPUT_FILES = 2


class MaintenanceError(RuntimeError):
    """Data or a tag differs after maintenance. The table's history still holds the old snapshots."""


def table_dir(spark, table: str) -> Path:
    rows = spark.sql(f"DESCRIBE TABLE EXTENDED {table}").collect()
    location = next(r.data_type for r in rows if r.col_name == "Location")
    return Path(location.removeprefix("file:"))


def disk_files(folder: Path) -> list[Path]:
    """Files under the table folder, without hidden ones: the local file system writes a '.<name>.crc'
    checksum beside every file, and Iceberg's orphan removal skips hidden files too."""
    return [Path(root) / n for root, _, names in os.walk(folder) for n in names if not n.startswith(".")]


def disk_usage(folder: Path) -> tuple[int, int]:
    """(files, bytes) under the table folder: data, metadata and anything left behind."""
    files = disk_files(folder)
    return len(files), sum(f.stat().st_size for f in files)


def unreferenced(spark, table: str, folder: Path) -> int:
    """Files on disk under the table folder that the table's metadata does not name."""
    queries = (f"SELECT file_path p FROM {table}.all_files", f"SELECT path p FROM {table}.all_manifests",
               f"SELECT manifest_list p FROM {table}.snapshots", f"SELECT file p FROM {table}.metadata_log_entries")
    named = {r.p.removeprefix("file:") for q in queries for r in spark.sql(q).collect()}
    on_disk = {str(f) for f in disk_files(folder) if f.name != "version-hint.text"}
    return len(on_disk - named)


def state(spark, table: str) -> dict:
    current = spark.sql(f"SELECT count(*) n, coalesce(sum(file_size_in_bytes), 0) b FROM {table}.files").first()
    every = spark.sql(f"SELECT count(*) n, coalesce(sum(file_size_in_bytes), 0) b "
                      f"FROM (SELECT DISTINCT file_path, file_size_in_bytes FROM {table}.all_data_files)").first()
    folder = table_dir(spark, table)
    disk_files, disk_bytes = disk_usage(folder)
    return {"snapshots": spark.table(f"{table}.snapshots").count(),
            "current_data_files": current.n, "current_data_bytes": current.b,
            "all_data_files": every.n, "all_data_bytes": every.b,
            "manifests": spark.table(f"{table}.manifests").count(),
            "disk_files": disk_files, "disk_bytes": disk_bytes,
            "unreferenced_files": unreferenced(spark, table, folder)}


def fingerprints(spark, table: str) -> dict:
    """Rows and hash of every column, for main and for every tag."""
    columns = ", ".join(f"`{c}`" for c in spark.table(table).columns)
    tags = [r.name for r in spark.sql(f"SELECT name FROM {table}.refs WHERE type = 'TAG'").collect()]
    out = {}
    for ref in ["main", *tags]:
        src = table if ref == "main" else f"{table} VERSION AS OF '{ref}'"
        r = spark.sql(f"SELECT count(*) n, sum(cast(xxhash64({columns}) AS DECIMAL(38,0))) h FROM {src}").first()
        out[ref] = [r.n, str(r.h)]
    return out


def _call(spark, procedure: str, args: str) -> list[dict]:
    return [r.asDict() for r in spark.sql(f"CALL {config.CATALOG}.system.{procedure}({args})").collect()]


def _ident(table: str) -> str:
    return table.split(".", 1)[1]                  # 'lake.kk.events' -> 'kk.events'


def orphans(spark, table: str, dry_run: bool) -> list[str]:
    older = (datetime.now(timezone.utc) - ORPHAN_AGE).strftime("%Y-%m-%d %H:%M:%S")
    rows = _call(spark, "remove_orphan_files", f"table => '{_ident(table)}', older_than => TIMESTAMP '{older}', "
                                               f"dry_run => {str(dry_run).lower()}")
    return sorted(r["orphan_file_location"] for r in rows)


PARTITION_SUFFIXES = ("_month", "_day")       # Iceberg's names for months() and days() partition fields


def _rewrite(spark, table: str, where: str | None = None, spec: int | None = None) -> list[dict]:
    """One rewrite_data_files call; where limits it to matching files, spec sets the output spec."""
    catalog = table.split(".", 1)[0]
    scope = f", where => '{where.replace(chr(39), chr(39) * 2)}'" if where else ""
    out_spec = f", 'output-spec-id', '{spec}'" if spec is not None else ""
    return [r.asDict() for r in spark.sql(
        f"CALL {catalog}.system.rewrite_data_files(table => '{table}'{scope}, "
        f"options => map('min-input-files', '{COMPACT_MIN_INPUT_FILES}'{out_spec}))").collect()]


def compact(spark, table: str) -> list[dict]:
    """Step 1: bin-pack small data files (a group needs >= COMPACT_MIN_INPUT_FILES files).

    A table never evolved is compacted in one call. After partition evolution (Phase 5, events:
    months -> days) a single call would write every group in the current spec and re-partition old
    months by day (work/tests/check_compaction_keeps_old_spec.py, check 1 and, for a table whose files
    are all still in the old spec, check 6). So an evolved table is compacted per spec, into itself
    (output-spec-id), and one call per calendar month of that spec's files: one call over all old
    months planned them as one group and rewrote every old file, single-file months included (check 5;
    evidence/phase7_two_spec_compaction_probe.txt, T3 against T4). A month is wholly in one spec,
    because a month reprocess replaces the whole month.
    """
    schema = spark.table(f"{table}.files").schema
    if "partition" not in schema.fieldNames():     # unpartitioned: no partition column (INC-006, check 7)
        return _rewrite(spark, table)
    fields = schema["partition"].dataType.fieldNames()
    time_fields = [f for f in fields for s in PARTITION_SUFFIXES if f.endswith(s)]
    specs = [r.spec_id for r in spark.sql(f"SELECT DISTINCT spec_id FROM {table}.files ORDER BY 1").collect()]
    if len(time_fields) <= 1 and len(specs) <= 1:
        return _rewrite(spark, table)
    sources = {f[: -len(s)] for f in time_fields for s in PARTITION_SUFFIXES if f.endswith(s)}
    if len(sources) != 1:
        raise MaintenanceError(f"{table}: cannot compact specs {specs} of partition fields {fields} separately")
    col = sources.pop()
    groups = spark.sql(f"SELECT DISTINCT spec_id, date_trunc('MM', readable_metrics.{col}.lower_bound) m "
                       f"FROM {table}.files ORDER BY 1, 2").collect()
    done = []
    for g in groups:
        if g.m is None:   # no column metrics on a file: its month is unknown, so no safe where
            raise MaintenanceError(f"{table}: a spec {g.spec_id} file has no {col} bounds; cannot compact per month")
        start = g.m.date()
        end = date(start.year + start.month // 12, start.month % 12 + 1, 1)
        where = f"{col} >= TIMESTAMP '{start} 00:00:00' AND {col} < TIMESTAMP '{end} 00:00:00'"
        done += _rewrite(spark, table, where, g.spec_id)
    return done


def operations(spark, table: str) -> dict:
    """Steps 1-4 of the module docstring; returns each procedure's own counts."""
    ident, now = _ident(table), datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    done = {"rewrite_data_files": compact(spark, table),
            "rewrite_manifests": _call(spark, "rewrite_manifests", f"table => '{ident}'"),
            "expire_snapshots": _call(spark, "expire_snapshots",
                                      f"table => '{ident}', older_than => TIMESTAMP '{now}', "
                                      f"retain_last => {KEEP_SNAPSHOTS}")}
    return {k: v[0] if len(v) == 1 else v for k, v in done.items()}


def maintain_table(spark, table: str, dry_run: bool = False) -> dict:
    """One table: before state, operations (or the orphan dry run), after state, data check."""
    result = {"table": table, "before": state(spark, table)}
    if dry_run:
        result["orphans"] = orphans(spark, table, dry_run=True)
        return result
    before_fp = fingerprints(spark, table)
    result["operations"] = operations(spark, table)
    result["orphans"] = orphans(spark, table, dry_run=False)
    result["after"] = state(spark, table)
    after_fp = fingerprints(spark, table)
    result["data_unchanged"] = before_fp == after_fp
    result["fingerprints"] = after_fp
    if before_fp != after_fp:
        raise MaintenanceError(f"{table}: data or a tag changed during maintenance: {before_fp} -> {after_fp}")
    return result


def _summary(r: dict) -> str:
    b, a = r["before"], r.get("after", {})
    keys = ("snapshots", "current_data_files", "all_data_files", "manifests", "disk_files", "disk_bytes",
            "unreferenced_files")
    return " ".join(f"{k}={b[k]}->{a.get(k, '-')}" for k in keys) + f" orphans={len(r['orphans'])}"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--dataset", required=True, choices=sorted(config.NAMESPACES))
    ap.add_argument("--dry-run", action="store_true", help="states and orphan candidates only; change nothing")
    args = ap.parse_args()
    ns = config.namespace(args.dataset)
    spark = config.spark_session(f"maintain_tables_{args.dataset}")
    results = []
    try:
        tables = sorted(r.tableName for r in spark.sql(f"SHOW TABLES IN {ns}").collect())
        log.info("dataset=%s namespace=%s dry_run=%s tables=%s keep=%d orphan_age=%s",
                 args.dataset, ns, args.dry_run, tables, KEEP_SNAPSHOTS, ORPHAN_AGE)
        for name in tables:
            with step(log, f"maintain {name}") as s:
                try:
                    results.append(maintain_table(spark, f"{ns}.{name}", args.dry_run))
                except Exception as exc:          # recorded in the report, then re-raised
                    results.append({"table": f"{ns}.{name}", "error": f"{type(exc).__name__}: {exc}"})
                    raise
                log.info("%s %s", name, _summary(results[-1]))
                s.update(orphans=len(results[-1]["orphans"]))
    finally:
        spark.stop()
        config.REPORT_DIR.mkdir(parents=True, exist_ok=True)
        out = config.REPORT_DIR / f"maintenance_{args.dataset}.json"
        out.write_text(json.dumps({"dataset": args.dataset, "dry_run": args.dry_run, "keep_snapshots": KEEP_SNAPSHOTS,
                                   "orphan_age": str(ORPHAN_AGE), "tables": results}, indent=1, default=str))
        log.info("report %s", out)
    return 0


if __name__ == "__main__":
    sys.exit(main())
