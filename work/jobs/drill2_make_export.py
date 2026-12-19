"""Drill 2 setup: a new order export with one changed column, dropped beside the dev history.

    docker compose exec -T spark spark-submit /home/jovyan/work/jobs/drill2_make_export.py   # spark-submit puts pyspark on the path; no Spark session is started

Builds /home/jovyan/data/drill2, a folder beside dev and history:
  * every dev export, as a symbolic link to the dev file (the raw exports are evidence: they are
    only read, never copied, changed or moved; the dev folder stays read-only);
  * one new file, orders/export_date=2026-10-09/part-00000.parquet: a re-export of the dev file
    orders/export_date=2026-10-02 (September's orders), the way the November 2025 export was
    re-delivered (F-01), with two differences:
      - the column discount_ghs is renamed discount_amount_ghs (same values, same type);
      - exported_at is 7 days later, so under the re-export rule (newest copy wins, ADR-003)
        these copies would replace September's lines if the file were read.
Read silently with the production schema, the renamed column would come back NULL on every line
of the export (tools/drill2_silent_read.py). A NULL discount is not a reject reason, so the lines
would load; their discount would sum to 0 and their net revenue (quantity * price - discount) would
be NULL, so they would drop out of the revenue sums while their orders still counted. The drill tests that
the schema gate stops the run instead (build_history.py --dataset drill2).
Refuses to run if /home/jovyan/data/drill2 exists. Edge cases: the source export must exist and
hold discount_ghs; hidden paths (starting with '.' or '_') are not linked, as the gate skips them.
"""

import sys
from datetime import timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent))   # work/jobs

import config  # noqa: E402
from common.logs import get_logger  # noqa: E402

log = get_logger("drill2_make_export")
SOURCE_EXPORT = "orders/export_date=2026-10-02/part-00000.parquet"
NEW_EXPORT = "orders/export_date=2026-10-09/part-00000.parquet"
RENAMED = ("discount_ghs", "discount_amount_ghs")
EXPORT_DELAY = timedelta(days=7)


def link_dev(dev: Path, drill: Path) -> int:
    """Real folders, one symbolic link per dev export file; returns the number of links."""
    links = 0
    for path in sorted(p for p in dev.rglob("*") if p.is_file()):
        rel = path.relative_to(dev)
        if any(part.startswith((".", "_")) for part in rel.parts):
            continue
        (drill / rel).parent.mkdir(parents=True, exist_ok=True)
        (drill / rel).symlink_to(path)
        links += 1
    return links


def changed_export(source: Path) -> pa.Table:
    """The source export with the column renamed and exported_at moved later."""
    # partitioning=None: read the footer's columns only. The default reads the folder name
    # export_date=... as a column, which the first drill run (2026-12-18) wrote into the new file.
    table = pq.read_table(source, partitioning=None)
    if RENAMED[0] not in table.column_names:
        raise ValueError(f"{source} has no column {RENAMED[0]}")
    names = [RENAMED[1] if n == RENAMED[0] else n for n in table.column_names]
    table = table.rename_columns(names)
    later = pc.add(table["exported_at"], pa.scalar(EXPORT_DELAY, pa.duration("us")))
    return table.set_column(table.column_names.index("exported_at"), "exported_at", later)


def main() -> None:
    dev, drill = config.dataset_dir("dev"), config.dataset_dir("drill2")
    if drill.exists():
        raise SystemExit(f"refusing: {drill} exists")
    links = link_dev(dev, drill)
    table = changed_export(dev / SOURCE_EXPORT)
    (drill / NEW_EXPORT).parent.mkdir(parents=True)
    pq.write_table(table, drill / NEW_EXPORT)
    log.info("drill2 folder %s: %d links to dev exports, 1 new file %s", drill, links, NEW_EXPORT)
    log.info("new file: %d rows, columns %s", table.num_rows, table.column_names)
    log.info("exported_at %s .. %s (source + %s)", pc.min(table["exported_at"]),
             pc.max(table["exported_at"]), EXPORT_DELAY)


if __name__ == "__main__":
    main()
