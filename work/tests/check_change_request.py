# suite: lake (reads a built lake; run on its own, PIPELINE.md "Tests")
"""Proof for Phase 5 (the mid-lab change): the tables change without rewriting history (read only).

    spark-submit /home/jovyan/work/tests/check_change_request.py <mode> --dataset dev|history [--month 2026-02]

Writes only work/reports/phase5_<dataset>_before.json (mode capture). Modes, in the order of the
change (PHASES.md decisions 5.1-5.4; work/scratch/phase5/DESIGN.md):

  capture            before the change: data files, spec, snapshots and answers of events and
                     order_lines.
  after-alter        after change_request.py, before any data is written:
    A1 events partitioning is now days(event_ts) (DESCRIBE TABLE)
    A2 order_lines has correction_reason, a STRING with a COMMENT
    A3 both tables hold exactly the captured data files (nothing rewritten, added or removed)
    A4 both tables' main snapshot is the captured one (the ALTERs wrote no data)
    A5 answers unchanged: per month (rows, content hash) of both tables, and Adwoa's 90-day query
    A6 correction_reason is NULL on every line (no backfill)
  after-run          after build_history --from-step order_lines (corrections run again, the reasons
                     are filled) and a month reprocess of --month M:
    R1 events: every month but M holds its captured files, still of the captured spec; M's files
       are of the new spec
    R2 answers unchanged, every month, both tables (A5)
    R3 correction_reason is set on exactly the lines in corrections_applied, equal to its reason
    R4 the latest reconciliation run balances (balance_ok on every row)
  after-maintenance  after maintain_tables.py:
    M1 events: every month but M is still of the captured spec (compaction did not re-partition
       old history)
    M2 answers unchanged (A5)
"Content hash" covers every column except loaded_run_id (it changes on any rewrite) and
correction_reason (new); so it proves the evolution and the reprocess changed no value.
"""

import argparse
import hashlib
import json
import sys
from pathlib import Path

import jobs_path  # noqa: E402,F401  (work/jobs and work/tests on sys.path)

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

import config  # noqa: E402
import lake_files  # noqa: E402

REPORTS = Path("/home/jovyan/work/reports")
TABLES = {"events": "event_ts", "order_lines": "order_ts"}
NOT_HASHED = {"loaded_run_id", "correction_reason"}
LAST_DAYS = 90                                       # context/lab_brief.md line 30


def months(spark: SparkSession, table: str, ts: str, columns: list[str]) -> dict[str, list]:
    """{yyyy-MM: [rows, sum of xxhash64 over the given columns]}."""
    rows = (spark.table(table).groupBy(F.date_format(ts, "yyyy-MM").alias("m"))
            .agg(F.count("*").alias("n"), F.sum(F.xxhash64(*columns).cast("decimal(38,0)")).alias("h")).collect())
    return {r.m: [r.n, str(r.h)] for r in rows}


def q90(spark: SparkSession, ns: str) -> str:
    """Adwoa's question: last 90 days by day, category and event type; sha256 of the sorted answer."""
    rows = spark.sql(f"""SELECT to_date(e.event_ts) d, p.category, e.event_type, count(*) n
        FROM {ns}.events e JOIN {ns}.products p ON p.product_id = e.product_id
        WHERE e.event_ts >= TIMESTAMP '{config.HISTORY_END_EXCLUSIVE}' - INTERVAL {LAST_DAYS} DAYS
          AND e.event_ts < TIMESTAMP '{config.HISTORY_END_EXCLUSIVE}'
        GROUP BY 1, 2, 3""").collect()
    return hashlib.sha256(repr(sorted(tuple(map(str, r)) for r in rows)).encode()).hexdigest()


def partitioning(spark: SparkSession, table: str) -> str:
    rows = spark.sql(f"DESCRIBE TABLE {table}").collect()
    start = next(i for i, r in enumerate(rows) if r.col_name.strip() == "# Partitioning")
    return ", ".join(r.data_type for r in rows[start + 1:] if r.col_name.startswith("Part "))


def state(spark: SparkSession, ns: str, columns: dict | None = None) -> dict:
    out: dict = {"q90": q90(spark, ns), "tables": {}}
    for name, ts in TABLES.items():
        t = f"{ns}.{name}"
        cols = (columns or {}).get(name) or [c for c in spark.table(t).columns if c not in NOT_HASHED]
        out["tables"][name] = {
            "columns": cols, "partitioning": partitioning(spark, t),
            "main": spark.sql(f"SELECT snapshot_id FROM {t}.refs WHERE name = 'main'").first().snapshot_id,
            "files": lake_files.files(spark, t), "months": months(spark, t, ts, cols)}
    return out


def check(code: str, ok: bool, detail: str) -> list[str]:
    print(f"{'OK  ' if ok else 'FAIL'} [{code}] {detail}")
    return [] if ok else [f"{code}: {detail}"]


def same_answers(code: str, pre: dict, now: dict) -> list[str]:
    fails = check(code, now["q90"] == pre["q90"], f"90-day answer {'unchanged' if now['q90'] == pre['q90'] else 'CHANGED'}")
    for name in TABLES:
        a, b = pre["tables"][name]["months"], now["tables"][name]["months"]
        diff = sorted(m for m in set(a) | set(b) if a.get(m) != b.get(m))
        fails += check(code, not diff, f"{name}: {len(a)} months, differing: {diff or 'none'}")
    return fails


def by_month(files: list[dict]) -> dict[str, list]:
    out: dict = {}
    for f in files:
        out.setdefault(f["month"], []).append((f["file_path"], f["spec_id"]))
    return {m: sorted(v) for m, v in out.items()}


def after_alter(spark: SparkSession, ns: str, pre: dict, now: dict) -> list[str]:
    fails = check("A1", now["tables"]["events"]["partitioning"] == "days(event_ts)",
                  f"events partitioning {pre['tables']['events']['partitioning']} -> "
                  f"{now['tables']['events']['partitioning']}")
    col = [r for r in spark.sql(f"DESCRIBE TABLE {ns}.order_lines").collect() if r.col_name == "correction_reason"]
    fails += check("A2", bool(col) and col[0].data_type == "string" and bool(col[0].comment),
                   f"order_lines.correction_reason {[tuple(c) for c in col] or 'missing'}")
    for name in TABLES:
        a = sorted(f["file_path"] for f in pre["tables"][name]["files"])
        b = sorted(f["file_path"] for f in now["tables"][name]["files"])
        fails += check("A3", a == b, f"{name}: {len(a)} data files before, {len(b)} after, identical: {a == b}")
        fails += check("A4", pre["tables"][name]["main"] == now["tables"][name]["main"],
                       f"{name}: main snapshot {pre['tables'][name]['main']} -> {now['tables'][name]['main']}")
    fails += same_answers("A5", pre, now)
    if not col:
        return fails + check("A6", False, "no correction_reason column to check")
    filled = spark.table(f"{ns}.order_lines").where(F.col("correction_reason").isNotNull()).count()
    return fails + check("A6", filled == 0, f"lines with a correction_reason: {filled}")


def after_run(spark: SparkSession, ns: str, pre: dict, now: dict, month: str) -> list[str]:
    before, current = by_month(pre["tables"]["events"]["files"]), by_month(now["tables"]["events"]["files"])
    old_specs = {s for v in before.values() for _, s in v}
    moved = sorted(m for m in before if m != month and before[m] != current.get(m))
    new_m = {s for _, s in current.get(month, [])}
    fails = check("R1", not moved and bool(new_m) and not (new_m & old_specs),
                  f"events: months other than {month} changed: {moved or 'none'}; {month}: "
                  f"{len(current.get(month, []))} files of spec {sorted(new_m)} (old spec {sorted(old_specs)})")
    fails += same_answers("R2", pre, now)
    lines = spark.table(f"{ns}.order_lines").where(F.col("correction_reason").isNotNull()).select(
        "order_id", "line_no", "correction_reason")
    applied = spark.table(f"{ns}.corrections_applied").select("order_id", "line_no", F.col("reason").alias("r"))
    j = lines.join(applied, ["order_id", "line_no"], "full_outer")
    bad = j.where(~F.col("correction_reason").eqNullSafe(F.col("r"))).count()
    fails += check("R3", bad == 0 and applied.count() > 0,
                   f"lines with a reason {lines.count()}, corrections applied {applied.count()}, mismatches {bad}")
    rec = spark.table(f"{ns}.reconciliation")
    last = rec.agg(F.max("checked_at")).first()[0]
    run = rec.where(F.col("checked_at") == last).select("run_id").first().run_id
    unbalanced = rec.where((F.col("run_id") == run) & ~F.col("balance_ok")).count()
    return fails + check("R4", unbalanced == 0, f"reconciliation run {run}: unbalanced rows {unbalanced}")


def after_maintenance(pre: dict, now: dict, month: str) -> list[str]:
    old = {f["spec_id"] for f in pre["tables"]["events"]["files"]}
    moved = sorted({f["month"] for f in now["tables"]["events"]["files"]
                    if f["month"] != month and f["spec_id"] not in old})
    fails = check("M1", not moved, f"events months re-partitioned by maintenance: {moved or 'none'}")
    return fails + same_answers("M2", pre, now)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("mode", choices=["capture", "after-alter", "after-run", "after-maintenance"])
    ap.add_argument("--dataset", required=True, choices=["dev", "history"])
    ap.add_argument("--month", default="2026-02", help="the month reprocessed after the change")
    args = ap.parse_args()
    ns, saved = config.namespace(args.dataset), REPORTS / f"phase5_{args.dataset}_before.json"
    spark = config.spark_session(f"check_change_request_{args.mode}")
    try:
        if args.mode == "capture":
            pre = state(spark, ns)
            saved.write_text(json.dumps(pre, indent=1, default=str), encoding="utf-8")
            print(f"CAPTURED {saved}: " + ", ".join(
                f"{n} {pre['tables'][n]['partitioning']} {len(pre['tables'][n]['files'])} files" for n in TABLES))
            fails: list[str] = []
        else:
            pre = json.loads(saved.read_text(encoding="utf-8"))
            now = json.loads(json.dumps(state(spark, ns, {n: pre["tables"][n]["columns"] for n in TABLES}),
                                        default=str))
            fails = {"after-alter": lambda: after_alter(spark, ns, pre, now),
                     "after-run": lambda: after_run(spark, ns, pre, now, args.month),
                     "after-maintenance": lambda: after_maintenance(pre, now, args.month)}[args.mode]()
    finally:
        spark.stop()
    print("PASS" if not fails else f"FAIL {len(fails)}: {fails}")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
