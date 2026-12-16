"""Single-month reprocess, called by build_history.py --month YYYY-MM (PHASES.md step 6, 6.1-6.9).

Order: (gate on the month's read set, in build_history) -> events of M -> order lines of M ->
corrections of M -> month reconciliation -> lift tables rebuilt whole. Products and promotions are
reused as they are. Each partitioned table changes only month M (6.2): one commit per table that
replaces M's files; rejects lose and regain only their rows of M. Other months' files are not
rewritten (work/tests/check_month_equals_rebuild.py proves it, and that M equals a full rebuild).
Several commits across tables, no multi-table transaction: a failure between two of them leaves
events of M new and order lines of M old; rerunning the month repairs it (6.9, runbook item).
"""

from collections import Counter

from common.lake import current_snapshot
from common.logs import get_logger, step
from steps import load_events, load_order_lines, month_corrections, month_scope, promo_performance, reconcile_month

log = get_logger("build_history")
NEEDED = ("products", "promotions", "events", "order_lines", "corrections_applied", "rejects", "reconciliation")


class MissingTableError(RuntimeError):
    """A month run needs tables a full rebuild creates. Nothing has been written."""


def require_tables(spark, ns: str) -> dict:
    """Stop before any write unless a full build created every table; returns the reused snapshots."""
    missing = [t for t in NEEDED if not spark.catalog.tableExists(f"{ns}.{t}")]
    if missing:
        raise MissingTableError(f"--month needs {missing} in {ns}; run a full rebuild first")
    return {t: current_snapshot(spark, f"{ns}.{t}") for t in ("products", "promotions")}


def _scope(month: str, allow_shrink: bool) -> dict:
    return {"month": month, "allow_shrink": allow_shrink, "bounds": month_scope.bounds(month),
            "raw_range": month_scope.order_raw_range(month), "purchase_range": month_scope.purchase_range(month)}


def run(spark, ns: str, dataset: str, run_id: str, month: str, checked: list, gate_raw: Counter,
        corrections_path: str, allow_shrink: bool = False) -> None:
    reused = require_tables(spark, ns)
    scope = _scope(month, allow_shrink)
    log.info("month %s allow_shrink=%s scope %s", month, allow_shrink,
             {k: [str(t) for t in v] for k, v in scope.items() if k not in ("month", "allow_shrink")})
    event_files = load_events.files_by_platform(checked)
    order_files = load_order_lines.files_by_contract(checked)
    with step(log, f"events {month}") as s:
        s.update(load_events.load_events(spark, event_files, ns, run_id, month, allow_shrink))
    lineage = {"from_step": None, "full_rebuild": False, "reused_snapshots": reused,
               "order_lines_from_events_snapshot": current_snapshot(spark, f"{ns}.events")}
    log.info("lineage %s", lineage)
    with step(log, f"order lines {month}") as s:
        s.update(load_order_lines.load_order_lines(spark, order_files, ns, run_id, scope))
    with step(log, f"corrections {month}") as s:
        summary = month_corrections.apply_month(spark, corrections_path, ns, run_id,
                                                current_snapshot(spark, f"{ns}.order_lines"), scope["bounds"])
        s.update({k: v for k, v in summary.items() if k.startswith("corrections")})
        log.info("corrections verify %s", summary["verify"])
        if "before" in summary:
            log.info("corrections before %s after %s", summary["before"], summary["after"])
    with step(log, f"reconcile {month}"):
        reconcile_month.run(spark, ns, dataset, run_id, month,
                            {"event_files": event_files, "order_files": order_files,
                             "corrections_path": corrections_path},
                            gate_raw, {"corrections": summary, **lineage})
    with step(log, "promo performance") as s:
        s.update(promo_performance.build(spark, ns, run_id))
