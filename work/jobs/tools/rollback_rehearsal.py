"""Rehearse runbook section 6: roll back every table a run wrote, and prove each is back exactly (Phase 7, B3).

    spark-submit /home/jovyan/work/jobs/tools/rollback_rehearsal.py --dataset dev capture    # read only
    spark-submit /home/jovyan/work/jobs/tools/rollback_rehearsal.py --dataset dev rollback   # WRITES the lake

capture: per table a build writes (tools/table_history.TABLES plus source_files), the current snapshot id, the current
schema id and the current partition spec, written to work/reports/rollback_rehearsal_<dataset>.json.
rollback: per table whose current snapshot differs from the captured one, CALL
lake.system.rollback_to_snapshot(table, captured id), as the runbook says (every table the run wrote,
not just one). Then, per table: PASS only if the current snapshot equals the captured one, and the
schema id and partition spec equal the captured ones (section 8's [med] claim that a rollback keeps the
current spec and schema). Exit 0 only if every table passes; a table missing in either state fails.
Edge cases: a table the run did not write is left alone and still checked; a captured snapshot that is
no longer an ancestor (expired, or a later unrelated commit) makes rollback_to_snapshot fail, which is
reported per table and fails the run; nothing is rolled back unless a capture file exists.
Content is checked separately with work/tests/check_golden.py (work/jobs/rehearse_rollback.sh).
"""

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import config  # noqa: E402
from common.lake import current_snapshot  # noqa: E402
from common.logs import get_logger  # noqa: E402
from table_history import TABLES as SHOWN_TABLES  # noqa: E402

log = get_logger("rollback_rehearsal")
# every table a build writes: the ones table_history shows, plus source_files (written first by every run)
TABLES = ("source_files",) + SHOWN_TABLES


def partitioning(spark, table: str) -> list[str]:
    """The table's current partition spec, as DESCRIBE TABLE EXTENDED lists it under '# Partitioning'."""
    rows = spark.sql(f"DESCRIBE TABLE EXTENDED {table}").collect()
    out, inside = [], False
    for r in rows:
        name = (r["col_name"] or "").strip()
        if name == "# Partitioning":
            inside = True
        elif inside and name.startswith("Part "):
            out.append(f"{name} {r['data_type']}")
        elif inside:
            break
    return out


def table_state(spark, table: str) -> dict:
    """Current snapshot, current schema id (newest metadata log entry) and current partition spec."""
    snap = current_snapshot(spark, table)
    meta = spark.sql(f"SELECT latest_schema_id s FROM {table}.metadata_log_entries "
                     f"ORDER BY timestamp DESC LIMIT 1").first()
    return {"snapshot": snap, "schema_id": meta["s"] if meta else None,
            "spec": partitioning(spark, table)}


def capture(spark, ns: str, out: Path) -> int:
    states = {name: table_state(spark, f"{ns}.{name}") for name in TABLES}
    out.write_text(json.dumps({"namespace": ns, "tables": states}, indent=1))
    for name, st in states.items():
        log.info("captured %-20s snapshot %s schema %s spec %s", name, st["snapshot"], st["schema_id"], st["spec"])
    return 0


def rollback(spark, ns: str, out: Path) -> int:
    if not out.is_file():
        log.error("no capture file %s; run capture before the run to undo", out)
        return 2
    before = json.loads(out.read_text())["tables"]
    failed = []
    for name in TABLES:
        table, want = f"{ns}.{name}", before.get(name, {})
        now = current_snapshot(spark, table)
        if want.get("snapshot") is None or now is None:
            failed.append(name)
            log.error("FAIL %s: missing (captured %s, now %s)", name, want.get("snapshot"), now)
            continue
        if now != want["snapshot"]:
            try:
                spark.sql(f"CALL {config.CATALOG}.system.rollback_to_snapshot('{table.split('.', 1)[1]}', {want['snapshot']})")
                log.info("rolled back %s: %s -> %s", name, now, want["snapshot"])
            except Exception as err:  # noqa: BLE001 - any Iceberg error is a failed rehearsal, reported per table
                failed.append(name)
                log.error("FAIL %s: rollback_to_snapshot raised %s", name, err)
                continue
        got = table_state(spark, table)
        ok = got == want
        log.info("%s %-20s snapshot %s schema %s spec %s (captured %s)", "PASS" if ok else "FAIL", name,
                 got["snapshot"], got["schema_id"], got["spec"], want)
        if not ok:
            failed.append(name)
    log.info("%s: %d of %d tables back to the captured state", "PASS" if not failed else "FAIL",
             len(TABLES) - len(failed), len(TABLES))
    return 1 if failed else 0


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--dataset", required=True, choices=sorted(config.NAMESPACES))
    ap.add_argument("mode", choices=["capture", "rollback"])
    args = ap.parse_args()
    spark = config.spark_session(f"rollback_rehearsal_{args.mode}")
    out = config.REPORT_DIR / f"rollback_rehearsal_{args.dataset}.json"
    ns = config.namespace(args.dataset)
    rc = capture(spark, ns, out) if args.mode == "capture" else rollback(spark, ns, out)
    spark.stop()
    return rc


if __name__ == "__main__":
    sys.exit(main())
