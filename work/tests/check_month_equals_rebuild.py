"""Proof that a single-month reprocess gives the same result as a full rebuild (PHASES.md 6.8).

Read only: it queries the lake and writes its own capture files to work/reports/. Usage, in order:

    spark-submit .../check_month_equals_rebuild.py capture-baseline --dataset dev   # once, after a full rebuild
    spark-submit .../check_month_equals_rebuild.py capture-pre      --dataset dev   # just before each month run
    (the student runs build_history.py --dataset dev --month YYYY-MM)
    spark-submit .../check_month_equals_rebuild.py compare --dataset dev --month YYYY-MM   # exit 0 = pass

Fingerprint of a group of rows = row count plus the sum of xxhash64 over every column except those
that change on every run (VOLATILE: run ids, load times, lineage snapshot ids), summed as
decimal(38,0) because a BIGINT sum overflows under ANSI.

compare checks, each printed as OK or FAIL:
  1 month M equals the full rebuild: M's fingerprints in events, order_lines, rejects (per source)
    and corrections_applied (by the corrected line's order month) equal the baseline.
  2 no other month changed: every other month's fingerprint equals the baseline, and every other
    month's data-file paths in events and order_lines equal the pre capture ("without touching
    the others", context/lab_brief.md line 26).
  3 month M was really rewritten: events and order_lines have a new main snapshot since the pre
    capture, and M's data-file paths differ. Without this a run that did nothing passes 1-2.
    rejects is not required to move (changed 2026-12-16, before any month run): a month without
    rejects (2026-03) deletes and appends nothing, which may commit nothing; its content is
    compared in checks 1-2.
  4 the tag before_corrections still points at the snapshot it held before (decision 6.5).
  5 promo_performance and promo_windows equal the baseline (decision 6.7).
  6 the month run reconciled: reconcile_<ds>.json is a new run with "month" = M and
    full_rebuild false, every row-id count in it is 0 and its gate mismatches are empty (added
    after the code review; all 8 month runs logged 0/0/0 and none), and all its reconciliation rows
    balance, with events rows for M (6.6).

Edge cases and limits:
  - capture-baseline stops unless the last build was a full rebuild (no --from-step) and wrote
    every row of events and order_lines, so a partial run can never serve as the "before".
  - rejects is partitioned by source, so a month run rewrites that source's files: for rejects
    only content per (source, month) is compared, never file paths.
  - corrections_applied is not required to get a new snapshot: a month with no corrections may
    commit nothing there. Its content is still compared in check 1-2.
  - A month or key present on one side only fails, so a lost or invented month cannot pass.
  - file_sets reads the first partition field and assumes months() partitioning: after the Phase 5
    partition evolution it must be revisited. capture-baseline needs a fresh full rebuild after any
    month run (every row must come from the rebuild), by design.
"""

import argparse
import json
import sys

sys.path.insert(0, "/home/jovyan/work/jobs")

from pyspark.sql import DataFrame, SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

import config  # noqa: E402

MONTH_COLUMN = {"events": "event_ts", "order_lines": "order_ts"}   # tables partitioned by months()
MUST_MOVE = ("events", "order_lines")                             # tables a month run always commits
PROMO_TABLES = ("promo_performance", "promo_windows")
VOLATILE = {"loaded_run_id", "run_id", "rejected_at", "applied_run_id", "before_snapshot_id",
            "after_snapshot_id", "events_snapshot_id", "order_lines_snapshot_id"}
TAG = "before_corrections"


def capture_path(ds: str, kind: str):
    return config.REPORT_DIR / f"month_test_{ds}_{kind}.json"


def stable_hash(df: DataFrame):
    """Sum of a row hash over the stable columns, as decimal(38,0) (ANSI overflow otherwise)."""
    return F.sum(F.xxhash64(*[c for c in df.columns if c not in VOLATILE]).cast("decimal(38,0)"))


def grouped(df: DataFrame, key) -> dict:
    """{key: [rows, hash as text]} for a frame grouped by one key expression."""
    rows = df.groupBy(key.alias("k")).agg(F.count(F.lit(1)).alias("n"), stable_hash(df).alias("h")).collect()
    return {str(r.k): [r.n, str(r.h)] for r in rows}


def fingerprints(spark: SparkSession, ns: str) -> dict:
    out = {t: grouped(spark.table(f"{ns}.{t}"), F.date_format(c, "yyyy-MM")) for t, c in MONTH_COLUMN.items()}
    rej = spark.table(f"{ns}.rejects")
    out["rejects"] = grouped(rej, F.concat_ws("|", "source", F.coalesce("data_month", F.lit("none"))))
    lines = spark.table(f"{ns}.order_lines").select("order_id", "line_no", "order_ts")
    applied = spark.table(f"{ns}.corrections_applied")
    joined = applied.join(lines, ["order_id", "line_no"], "left")
    month = F.coalesce(F.date_format("order_ts", "yyyy-MM"), F.lit("no_line"))
    out["corrections_applied"] = grouped(joined.select(*applied.columns, month.alias("_m")), F.col("_m"))
    for t in PROMO_TABLES:
        out[t] = grouped(spark.table(f"{ns}.{t}"), F.lit("all"))
    return out


def month_label(n: int) -> str:
    """Iceberg months() partition value (months since 1970-01) as yyyy-MM."""
    return f"{1970 + n // 12}-{n % 12 + 1:02d}"


def file_sets(spark: SparkSession, ns: str, table: str) -> dict:
    """{month: sorted data-file paths} of a months()-partitioned table's current snapshot."""
    files = spark.table(f"{ns}.{table}.files")
    field = files.schema["partition"].dataType.fields[0].name
    rows = files.select(F.col("partition").getField(field).alias("m"), "file_path").collect()
    out: dict = {}
    for r in rows:
        out.setdefault(month_label(r.m), []).append(r.file_path)
    return {m: sorted(p) for m, p in out.items()}


def refs(spark: SparkSession, ns: str, table: str) -> dict:
    return {r.name: r.snapshot_id for r in spark.table(f"{ns}.{table}.refs").collect()}


def last_reconcile(ds: str) -> dict:
    return json.loads((config.REPORT_DIR / f"reconcile_{ds}.json").read_text(encoding="utf-8"))


def capture_baseline(spark: SparkSession, ds: str, ns: str) -> list[str]:
    recon = last_reconcile(ds)
    if not recon.get("full_rebuild") or recon.get("month"):
        return [f"last build {recon['run_id']} is not a full rebuild (from_step={recon.get('from_step')}, "
                f"month={recon.get('month')}); run build_history.py without --from-step first"]
    for t in MONTH_COLUMN:
        runs = {r[0] for r in spark.table(f"{ns}.{t}").select("loaded_run_id").distinct().collect()}
        if runs != {recon["run_id"]}:
            return [f"{t} rows come from runs {sorted(runs)}, not only the full rebuild {recon['run_id']}"]
    data = {"run_id": recon["run_id"], "fingerprints": fingerprints(spark, ns)}
    capture_path(ds, "baseline").write_text(json.dumps(data, indent=1), encoding="utf-8")
    print(f"BASELINE saved from full rebuild {recon['run_id']}: "
          + ", ".join(f"{t} {len(v)} keys" for t, v in data["fingerprints"].items()))
    return []


def capture_pre(spark: SparkSession, ds: str, ns: str) -> list[str]:
    data = {"reconcile_run_id": last_reconcile(ds)["run_id"],
            "main": {t: refs(spark, ns, t).get("main") for t in (*MUST_MOVE, "rejects", "corrections_applied")},
            "tag": refs(spark, ns, "order_lines").get(TAG),
            "files": {t: file_sets(spark, ns, t) for t in MONTH_COLUMN}}
    capture_path(ds, "pre").write_text(json.dumps(data, indent=1), encoding="utf-8")
    print(f"PRE saved: main {data['main']}, tag {data['tag']}, "
          + ", ".join(f"{t} {sum(len(p) for p in data['files'][t].values())} files" for t in MONTH_COLUMN))
    return []


def compare_fingerprints(base: dict, now: dict, month: str) -> list[str]:
    """Checks 1, 2 (content) and 5: every group equal to the baseline, keys included."""
    fails = []
    for table, groups in base.items():
        current = now.get(table, {})
        keys = sorted(set(groups) | set(current))
        equal = sum(groups.get(k) == current.get(k) for k in keys)
        print(f"GROUPS {table}: {equal} of {len(keys)} equal to the full rebuild")
        for key in keys:
            in_m = key == month or key.endswith(f"|{month}")
            label = "1 month M equals rebuild" if in_m else "2 unchanged" if table not in PROMO_TABLES else "5 lift"
            ok = groups.get(key) == current.get(key)
            if in_m or not ok:
                print(f"{'OK  ' if ok else 'FAIL'} [{label}] {table} {key}: rebuild {groups.get(key)} now {current.get(key)}")
            if not ok:
                fails.append(f"{table} {key} differs from the full rebuild")
    return fails


def compare_files(pre: dict, now: dict, month: str) -> list[str]:
    """Check 2 (other months' files untouched) and check 3 (M's files replaced)."""
    fails = []
    for table, before in pre.items():
        current = now[table]
        for m in sorted(set(before) | set(current)):
            same = before.get(m) == current.get(m)
            if m == month and same:
                fails.append(f"[3 rewritten] {table} {m}: data files unchanged, the month was not reprocessed")
            elif m != month and not same:
                fails.append(f"[2 untouched] {table} {m}: data files changed {before.get(m)} -> {current.get(m)}")
        print(f"FILES {table}: {len(set(before) | set(current))} months compared, M {month} "
              f"{len(before.get(month, []))} -> {len(current.get(month, []))} files")
    return fails


def compare_refs(spark: SparkSession, ns: str, pre: dict) -> list[str]:
    """Check 3 (new commits) and check 4 (tag kept)."""
    fails = []
    for t in MUST_MOVE:
        now = refs(spark, ns, t).get("main")
        print(f"MAIN {t}: {pre['main'][t]} -> {now}")
        if now == pre["main"][t]:
            fails.append(f"[3 rewritten] {t}: no new snapshot since the pre capture")
    tag = refs(spark, ns, "order_lines").get(TAG)
    print(f"TAG {TAG}: {pre['tag']} -> {tag}")
    if tag != pre["tag"]:
        fails.append(f"[4 tag] {TAG} moved from {pre['tag']} to {tag}")
    return fails


def compare_reconcile(spark: SparkSession, ds: str, ns: str, pre: dict, month: str) -> list[str]:
    """Check 6: the month run reconciled its month, and every row balanced."""
    recon = last_reconcile(ds)
    run = recon["run_id"]
    if run == pre["reconcile_run_id"] or recon.get("month") != month or recon.get("full_rebuild"):
        return [f"[6 reconcile] last reconcile {run} is not a month run of {month} "
                f"(month={recon.get('month')}, full_rebuild={recon.get('full_rebuild')})"]
    bad_ids = {f"{g}.{k}": v for g, c in recon.get("row_ids", {}).items() for k, v in c.items() if v}
    if bad_ids or recon.get("gate_mismatches"):
        return [f"[6 reconcile] run {run}: row ids {bad_ids}, gate mismatches {recon.get('gate_mismatches')}"]
    rows = spark.table(f"{ns}.reconciliation").where(F.col("run_id") == run)
    agg = rows.agg(F.count(F.lit(1)).alias("n"), F.sum(F.when(~F.col("balance_ok"), 1).otherwise(0)).alias("bad"),
                   F.sum(F.when(F.col("source").startswith("events") & (F.col("data_month") == month), 1)
                         .otherwise(0)).alias("ev")).first()
    print(f"RECONCILE {run}: rows {agg.n}, unbalanced {agg.bad}, events rows for {month} {agg.ev}")
    if not agg.n or agg.bad or not agg.ev:
        return [f"[6 reconcile] run {run}: rows {agg.n}, unbalanced {agg.bad}, events rows for M {agg.ev}"]
    return []


def compare(spark: SparkSession, ds: str, ns: str, month: str) -> list[str]:
    base = json.loads(capture_path(ds, "baseline").read_text(encoding="utf-8"))
    pre = json.loads(capture_path(ds, "pre").read_text(encoding="utf-8"))
    print(f"COMPARE {ds} month {month} against full rebuild {base['run_id']}")
    fails = compare_fingerprints(base["fingerprints"], fingerprints(spark, ns), month)
    fails += compare_files(pre["files"], {t: file_sets(spark, ns, t) for t in MONTH_COLUMN}, month)
    fails += compare_refs(spark, ns, pre)
    return fails + compare_reconcile(spark, ds, ns, pre, month)


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("mode", choices=["capture-baseline", "capture-pre", "compare"])
    p.add_argument("--dataset", required=True, choices=sorted(config.NAMESPACES))
    p.add_argument("--month", help="yyyy-MM, required by compare")
    args = p.parse_args()
    if args.mode == "compare" and not args.month:
        p.error("compare needs --month")
    spark = config.spark_session(f"check_month_equals_rebuild_{args.mode}")
    ns = config.namespace(args.dataset)
    try:
        if args.mode == "capture-baseline":
            fails = capture_baseline(spark, args.dataset, ns)
        elif args.mode == "capture-pre":
            fails = capture_pre(spark, args.dataset, ns)
        else:
            fails = compare(spark, args.dataset, ns, args.month)
    finally:
        spark.stop()
    for f in fails:
        print("FAIL", f)
    print("PASS" if not fails else f"{len(fails)} FAILURES")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
