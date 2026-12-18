"""build_history.py: rebuild the curated Kloud Kart history in the `lake` catalog.

    spark-submit /home/jovyan/work/jobs/build_history.py --dataset dev
    spark-submit /home/jovyan/work/jobs/build_history.py --dataset history
    spark-submit /home/jovyan/work/jobs/build_history.py --dataset history --from-step order_lines
    spark-submit /home/jovyan/work/jobs/build_history.py --dataset history --month 2026-03

Steps, in order (Phase 3 adds the rest one at a time, each reconciled before the next):
  1. schema gate: every raw file checked against its contract; any mismatch stops the
     run before anything is written (schema_gate.py)
  1b. source files: every checked file gets a stable file_id in {ns}.source_files (steps/source_files.py,
     redesign STEP 1), before any write, on every kind of run
  2. reference: products and promotions (steps/load_reference.py)
  3. events: both clickstream platforms into one table (steps/load_events.py)
  Run order since 2026-12-18 (drill 1 follow-up): events, then reference, then order lines, so a run
  killed during the events write leaves products and promotions untouched; the numbering is kept.
  4. order lines: both export contracts into one table, newest export wins, order time from
     the purchase event (steps/load_order_lines.py; needs step 3's events)
  5. corrections: Finance's list as one MERGE into order_lines after tagging the snapshot
     before_corrections, verified by time travel (steps/apply_corrections.py). Always runs
     straight after order lines, in the same run (decision 4.2).
  6. reconcile (steps/reconcile.py): rows read = rows the gate counted, per source;
     raw = curated + rejected per source and month (events) or export file (order lines);
     for events, order lines and corrections, every raw row id lands exactly once in the curated table
     or rejects (events: per-file fingerprints from the footer counts, with the exact join only for a
     file that does not balance, or for every file with --deep-reconcile; steps/reconcile_events.py).
     Any failure fails the run (after recording it).
  7. promotion lift: promo_windows and promo_performance from the reconciled tables
     (steps/promo_performance.py; decisions/ADR-001, ADR-002). Runs only after the
     reconciliation passed, so no lift is published from unbalanced tables.

--from-step (decision of 2026-12-15, Phase 3 only): skip the load steps before the named one
and reuse their tables as they are; the gate and the full reconciliation still run, so the
reused tables are checked against the raw exports again. A partial run is not a full rebuild:
the Phase 3 evidence of a rebuild comes from a run without --from-step.

--month YYYY-MM (step 6, decisions 6.1-6.9): reprocess one month on its own, after a full build
created the tables (month_reprocess.py). The gate checks only the month's read set
(steps/month_scope.py); events, order lines and corrections change only that month; the month is
reconciled on its own (steps/reconcile_month.py); the lift tables are rebuilt whole. Not
combinable with --from-step.

Writes: Iceberg tables in lake.kk (history) or lake.kk_dev (dev), including
reconciliation, promo_windows and promo_performance; work/reports/schema_gate_<dataset>.json (every file checked, every file
skipped) and work/reports/reconcile_<dataset>.json.
Rerun-safe: every step replaces what it owns.
"""

import argparse
import json
import sys
from collections import Counter
from dataclasses import asdict
from pathlib import Path

import config
import month_reprocess
from common.lake import current_snapshot, new_run_id
from common.logs import get_logger, step
from schema_gate import SchemaGateError, run_gate
from steps import (apply_corrections, load_events, load_order_lines, month_scope, promo_performance, reconcile,
                   reconcile_events, source_files)
from steps.load_reference import load_products, load_promotions

log = get_logger("build_history")
LOAD_STEPS = ("reference", "events", "order_lines")      # build order; --from-step picks one
CORRECTIONS_FILE = "corrections/finance_corrections.csv"  # gate contract (schema_gate.py)


class MissingTableError(RuntimeError):
    """--from-step would reuse a table that does not exist yet. Nothing has been written."""


def reuse(spark, ns: str, table: str, from_step: str) -> int | None:
    """Log and return the snapshot a skipped step leaves in place, or stop if there is no table."""
    if not spark.catalog.tableExists(f"{ns}.{table}"):
        raise MissingTableError(f"--from-step {from_step} needs {ns}.{table}; run an earlier step first")
    snapshot = current_snapshot(spark, f"{ns}.{table}")
    log.info("SKIP (--from-step %s): reusing %s.%s at snapshot %s", from_step, ns, table, snapshot)
    return snapshot


def reused_reference(spark, ns: str, raw_by_source: Counter) -> list[dict]:
    """Reference counts for reconcile when the reference step is skipped (raw from the gate)."""
    return [{"source": s, "raw": raw_by_source[s], "curated": spark.table(f"{ns}.{s}").count(),
             "rejected": 0} for s in ("products", "promotions")]


def write_gate_report(dataset: str, run_id: str, checked: list, skipped: list[str], month: str | None = None) -> None:
    """Full runs write schema_gate_<dataset>.json; a month run its own file, so the full gate report stays."""
    config.REPORT_DIR.mkdir(parents=True, exist_ok=True)
    out = config.REPORT_DIR / f"schema_gate_{dataset}{'_' + month if month else ''}.json"
    out.write_text(json.dumps({"run_id": run_id, "dataset": dataset,
                               "checked": [asdict(c) for c in checked],
                               "skipped_hidden": skipped}, indent=1))
    log.info("gate report %s", out)


def write_failed_gate_report(dataset: str, run_id: str, err: SchemaGateError, month: str | None = None) -> Path:
    """A failed gate's report, beside (never over) the last good one: every problem, and what did pass."""
    config.REPORT_DIR.mkdir(parents=True, exist_ok=True)
    out = config.REPORT_DIR / f"schema_gate_{dataset}{'_' + month if month else ''}_failed.json"
    out.write_text(json.dumps({"status": "FAILED", "run_id": run_id, "dataset": dataset, "month": month,
                               "problems": err.problems, "checked": [asdict(c) for c in err.checked],
                               "skipped_hidden": err.skipped}, indent=1))
    log.error("gate FAILED: %d problem(s); report %s", len(err.problems), out)
    return out


def _month_rows(spark, ns: str, run_id: str, reference: list[dict], event_files: dict, deep: bool) -> tuple:
    """Reference (in total) and events (per month): balance rows plus the event row-id check.

    Raw rows per month: an independent re-read of event_ts. Curated rows per month and the row ids:
    per-file fingerprints (steps/reconcile_events.py, redesign STEP 4); deep: the exact join on every file.
    """
    raw = {(r["source"], None): r["raw"] for r in reference}
    curated = {(r["source"], None): r["curated"] for r in reference}
    raw.update(reconcile.counts(load_events.read_raw_ids(spark, event_files)))
    event_curated, event_ids = reconcile_events.full_check(spark, ns, event_files, deep)
    curated.update(event_curated)
    sources = [r["source"] for r in reference] + list(load_events.SOURCES.values())
    rows = reconcile.balance_rows(raw, curated, reconcile.rejected_counts(spark, ns, sources), run_id)
    return rows, event_ids


def _file_rows(spark, ns: str, run_id: str, order_files: dict) -> tuple:
    """Order lines (per export file, decision 3.8): balance rows plus the row-id check."""
    unit, sources = "source_file", [load_order_lines.SOURCE]
    raw_ids, curated_ids = load_order_lines.read_raw_ids(spark, order_files), load_order_lines.curated_ids(spark, ns)
    rows = reconcile.balance_rows(reconcile.counts(raw_ids, unit), reconcile.counts(curated_ids, unit),
                                  reconcile.rejected_counts(spark, ns, sources, unit), run_id, unit)
    return rows, reconcile.id_check(spark, ns, raw_ids, curated_ids, sources)


def _correction_rows(spark, ns: str, run_id: str, path: str) -> tuple:
    """Corrections (in total, one small file): balance rows plus the row-id check."""
    return reconcile.balance_and_ids(spark, ns, run_id, apply_corrections.read_raw_ids(spark, path),
                                     apply_corrections.curated_ids(spark, ns), [apply_corrections.SOURCE])


def reconcile_all(spark, ns: str, dataset: str, run_id: str, reference: list[dict],
                  inputs: dict, gate_raw: Counter, lineage: dict, deep: bool = False) -> None:
    """inputs: event_files, order_files, corrections_path and the corrections summary."""
    month_rows, event_ids = _month_rows(spark, ns, run_id, reference, inputs["event_files"], deep)
    file_rows, order_ids = _file_rows(spark, ns, run_id, inputs["order_files"])
    corr_rows, corr_ids = _correction_rows(spark, ns, run_id, inputs["corrections_path"])
    rows = month_rows + file_rows + corr_rows
    ids = {"events": event_ids, "order_lines": order_ids, "corrections": corr_ids}
    gate = reconcile.gate_mismatches(rows, gate_raw)
    months = load_order_lines.month_report(spark, ns)
    for r in rows:
        unit = r["source_file"].split("/")[-2] if r["source_file"] else r["data_month"]
        log.info("balance %s %s raw=%d curated=%d rejected=%d %s %s", r["source"], unit,
                 r["raw_rows"], r["curated_rows"], r["rejected_rows"], r["rejected_by_reason"],
                 "OK" if r["balance_ok"] else "FAIL")
    log.info("gate mismatches %s; row ids %s", gate or "none", ids)
    log.info("order lines per corrected month %s; lines moved month %d",
             months["curated_per_month"], months["lines_moved_month"])
    reconcile.record(spark, ns, rows)
    log.info("reconcile report %s", reconcile.write_report(dataset, run_id, rows, gate, ids,
                                                           {"order_lines_months": months,
                                                            "corrections": inputs["corrections"], **lineage}))
    reconcile.fail_if_unbalanced(rows, gate, ids)


def gate(root, dataset: str, run_id: str, month: str | None = None) -> tuple[list, Counter]:
    """Schema gate over every raw file (or the month's read set); returns the checked files and gate rows per source."""
    include = (lambda rel: month_scope.in_read_set(rel, month)) if month else None
    with step(log, "schema gate") as s:
        try:
            checked, skipped = run_gate(root, include)
        except SchemaGateError as err:
            write_failed_gate_report(dataset, run_id, err, month)
            raise
        write_gate_report(dataset, run_id, checked, skipped, month)
        raw_by_source = Counter()
        for c in checked:
            raw_by_source[c.source] += c.rows
        s.update(files=len(checked), skipped_hidden=len(skipped), **raw_by_source)
        for path in skipped:
            log.warning("skipped hidden path (not an export): %s", path)
    return checked, raw_by_source


def reference(spark, root, ns: str, run_id: str, from_step: str, raw_by_source: Counter,
              reused: dict, run: bool) -> list[dict]:
    """Load products and promotions, or reuse them (recording their snapshots in reused)."""
    if not run:
        for table in ("products", "promotions"):
            reused[table] = reuse(spark, ns, table, from_step)
        return reused_reference(spark, ns, raw_by_source)
    with step(log, "reference") as s:
        results = [load_products(spark, root / "reference/products.parquet", ns, run_id),
                   load_promotions(spark, root / "reference/promotions.csv", ns, run_id)]
        s.update({r["source"]: r["curated"] for r in results})
    return results


def orders_and_corrections(spark, root, ns: str, run_id: str, checked: list) -> dict:
    """Order lines, then the corrections on the snapshot just written (decision 4.2)."""
    order_files = load_order_lines.files_by_contract(checked)
    with step(log, "order lines") as s:
        s.update(load_order_lines.load_order_lines(spark, order_files, ns, run_id))
    path = str(root / CORRECTIONS_FILE)
    with step(log, "corrections") as s:
        summary = apply_corrections.apply_corrections(
            spark, path, ns, run_id, current_snapshot(spark, f"{ns}.order_lines"))
        s.update({k: v for k, v in summary.items() if k.startswith("corrections.")})
        log.info("corrections verify %s", summary["verify"])
        log.info("corrections before %s after %s", summary["before"], summary["after"])
    return {"order_files": order_files, "corrections_path": path, "corrections": summary}


def full_build(spark, root, ns: str, args, run_id: str, checked: list, raw_by_source: Counter) -> None:
    """Steps 2-7 of the module docstring, from --from-step on."""
    # order_lines is the last load step, so it always runs; reference and events may be reused.
    runs = {name: i >= LOAD_STEPS.index(args.from_step) for i, name in enumerate(LOAD_STEPS)}
    reused = {}
    # Events first, then reference (drill 1 follow-up, PHASES 7.p7): events read neither products nor
    # promotions, so a run killed in its longest step leaves those two tables untouched. Order lines
    # need promotions (unknown codes stop the run), so reference still comes before them.
    event_files = load_events.files_by_platform(checked)
    if runs["events"]:
        with step(log, "events") as s:
            s.update(load_events.load_events(spark, event_files, ns, run_id))
    else:
        reused["events"] = reuse(spark, ns, "events", args.from_step)
    results = reference(spark, root, ns, run_id, args.from_step, raw_by_source, reused, runs["reference"])
    # Lineage for the audit (review 2026-12-15): which run kind, and which events snapshot
    # order_ts was taken from; a partial run must never pass for a full rebuild.
    lineage = {"from_step": args.from_step, "full_rebuild": args.from_step == LOAD_STEPS[0],
               "reused_snapshots": reused,
               "order_lines_from_events_snapshot": current_snapshot(spark, f"{ns}.events")}
    log.info("lineage %s", lineage)
    inputs = orders_and_corrections(spark, root, ns, run_id, checked)
    inputs["event_files"] = event_files
    with step(log, "reconcile"):
        reconcile_all(spark, ns, args.dataset, run_id, results, inputs, raw_by_source, lineage, args.deep_reconcile)
    with step(log, "promo performance") as s:
        s.update(promo_performance.build(spark, ns, run_id))


def parse_args():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--dataset", required=True, choices=sorted(config.NAMESPACES))
    ap.add_argument("--from-step", choices=LOAD_STEPS,
                    help="skip earlier load steps and reuse their tables (gate and reconcile always run)")
    ap.add_argument("--month", help="reprocess one month, yyyy-MM, on its own (step 6)")
    ap.add_argument("--deep-reconcile", action="store_true",
                    help="full build: check every event row id by the exact join, not only files whose "
                         "fingerprint differs (redesign STEP 4; drills and ADR evidence)")
    ap.add_argument("--allow-shrink", action="store_true",
                    help="with --month: let the month end with fewer rows than it has now (review 6.12)")
    args = ap.parse_args()
    if args.month and args.from_step:
        ap.error("--month and --from-step cannot be combined (decision 6.1)")
    if args.deep_reconcile and args.month:
        ap.error("--deep-reconcile applies to a full build")
    if args.allow_shrink and not args.month:
        ap.error("--allow-shrink only applies to --month")
    if args.month:
        try:
            args.month = month_scope.validate(args.month)
        except month_scope.MonthError as exc:
            ap.error(str(exc))
    args.from_step = args.from_step or LOAD_STEPS[0]
    return args


def main() -> int:
    args = parse_args()
    root, ns, run_id = config.dataset_dir(args.dataset), config.namespace(args.dataset), new_run_id()
    kind = f"month={args.month}" if args.month else f"from_step={args.from_step}"
    log.info("run %s dataset=%s namespace=%s %s", run_id, args.dataset, ns, kind)

    checked, raw_by_source = gate(root, args.dataset, run_id, args.month)

    spark = config.spark_session(f"build_history_{args.dataset}")
    try:
        with step(log, "source files") as s:                 # redesign STEP 1: stable file_ids first
            s.update(source_files.register(spark, ns, checked, run_id))
        if args.month:
            month_reprocess.run(spark, ns, args.dataset, run_id, args.month, checked, raw_by_source,
                                str(root / CORRECTIONS_FILE), args.allow_shrink)
        else:
            full_build(spark, root, ns, args, run_id, checked, raw_by_source)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
