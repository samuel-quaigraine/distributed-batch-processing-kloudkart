"""Print the curated tables' own history (read only): the evidence for "what state was it left in".

    spark-submit /home/jovyan/work/jobs/tools/table_history.py --dataset dev [--last 4]

Per table of the namespace: the current snapshot, the last N snapshots (time, id, operation,
added / deleted records and data files), its refs (tags), and parquet files on disk under the table's
data folder that no snapshot of the table references (unreferenced: what a killed write leaves).
Writes nothing to the lake; logs through the shared logger (console and work/logs/table_history.log). Edge cases: a table that does not exist is reported as MISSING,
not an error; an empty table has no current snapshot.
"""

import argparse
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))   # work/jobs

import config  # noqa: E402
from common.logs import get_logger  # noqa: E402

log = get_logger("table_history")

TABLES = ("products", "promotions", "events", "rejects", "order_lines", "corrections_applied",
          "reconciliation", "promo_windows", "promo_performance")


def _local(path: str) -> str:
    return path.removeprefix("file:")


def unreferenced(spark, table: str, folder: str) -> list[str]:
    """Parquet files on disk under the table's data folder that no snapshot references."""
    on_disk = {os.path.join(d, f) for d, _, files in os.walk(folder) for f in files
               if f.endswith(".parquet") and not f.startswith(".")}
    known = {_local(r.file_path) for r in spark.sql(f"SELECT file_path FROM {table}.all_data_files").collect()}
    return sorted(on_disk - known)


def report(spark, ns: str, name: str, last: int) -> None:
    table = f"{config.CATALOG}.{ns}.{name}"
    if not spark.catalog.tableExists(table):
        log.info(f"== {table}: MISSING")
        return
    snaps = spark.sql(
        f"SELECT committed_at, snapshot_id, operation, summary['added-records'] AS add_rec, "
        f"summary['deleted-records'] AS del_rec, summary['added-data-files'] AS add_files, "
        f"summary['deleted-data-files'] AS del_files FROM {table}.snapshots "
        f"ORDER BY committed_at DESC LIMIT {last}").collect()
    current = spark.sql(f"SELECT snapshot_id FROM {table}.history WHERE is_current_ancestor "
                        f"ORDER BY made_current_at DESC LIMIT 1").collect()
    refs = spark.sql(f"SELECT name, type, snapshot_id FROM {table}.refs ORDER BY name").collect()
    warehouse = spark.conf.get(f"spark.sql.catalog.{config.CATALOG}.warehouse")
    folder = os.path.join(_local(warehouse), ns, name, "data")
    loose = unreferenced(spark, table, folder) if os.path.isdir(folder) else []
    log.info(f"== {table}: current {current[0].snapshot_id if current else None}")
    for s in snaps:
        log.info(f"   {s.committed_at}  {s.snapshot_id}  {s.operation:<9} +rec {s.add_rec} -rec {s.del_rec} "
              f"+files {s.add_files} -files {s.del_files}")
    log.info("   refs: " + ", ".join(f"{r.name}({r.type})={r.snapshot_id}" for r in refs))
    log.info(f"   unreferenced parquet files on disk: {len(loose)}, "
          f"{sum(os.path.getsize(p) for p in loose):,} bytes")
    for p in loose[:5]:
        log.info(f"     {p}")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", required=True, choices=sorted(config.NAMESPACES))
    ap.add_argument("--last", type=int, default=4)
    args = ap.parse_args()
    spark = config.spark_session("table_history")
    ns = config.NAMESPACES[args.dataset]
    for name in TABLES:
        report(spark, ns, name, args.last)
    spark.stop()


if __name__ == "__main__":
    main()
