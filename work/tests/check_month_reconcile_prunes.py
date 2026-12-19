# suite: lake (reads a built lake; run on its own, PIPELINE.md "Tests")
"""Proof for tuning fix 1: the month reconcile reads only month M of the curated events (PHASES.md, Phase 4).

Read only. Usage (exit 0 = pass):

    spark-submit /home/jovyan/work/tests/check_month_reconcile_prunes.py --dataset dev

Background: steps/reconcile_month.py selected month M of lake.<ns>.events by date_format(event_ts),
a computed column that Iceberg cannot use to skip files, so a month run scanned every month
(evidence/phase4_why_slow_month_history_2026-03_stages.txt). The fix selects by an event_ts range.

Checks, per month, each printed OK or FAIL:
  1 pruning: the Iceberg scan of reconcile_month.month_curated_events() carries the event_ts range
    in its pushed filters ("filters=" of the BatchScan node), so files outside M are skipped.
  2 same rows: the rows it returns equal the rows of load_events.curated_ids() whose data_month is M
    (count, and a sum of xxhash64 over the returned columns), so the fix changes no result.
Months: the first and last of the history, the platform switch, and the Phase 3 test months.
Edge cases: a month with no events would pass check 2 trivially, so check 2 also requires rows > 0;
a plan without an Iceberg BatchScan of the events table fails check 1 (nothing to inspect).
"""

import argparse
import sys

import jobs_path  # noqa: E402,F401  (work/jobs and work/tests on sys.path)

from pyspark.sql import DataFrame  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

import config  # noqa: E402
from common.logs import get_logger  # noqa: E402
from steps import load_events, reconcile_month  # noqa: E402

log = get_logger("check_month_reconcile_prunes")
MONTHS = ("2024-10", "2025-07", "2025-11", "2026-03", "2026-09")


def scan_filters(df: DataFrame, table: str) -> str:
    """The pushed-filter text of the BatchScan node that reads `table`, or '' if there is none."""
    plan = df._jdf.queryExecution().executedPlan().toString()
    for line in plan.splitlines():
        if "BatchScan" in line and table in line:
            return line[line.find("filters="):] if "filters=" in line else ""
    return ""


def fingerprint(df: DataFrame) -> tuple[int, int]:
    row = df.select(F.count(F.lit(1)).alias("n"),
                    F.sum(F.xxhash64(*df.columns).cast("decimal(38,0)")).alias("h")).first()
    return row["n"], int(row["h"] or 0)


def check_month(spark, ns: str, month: str) -> list[str]:
    failures = []
    fixed = reconcile_month.month_curated_events(spark, ns, month)
    filters = scan_filters(fixed, f"{ns}.events")
    pruned = "event_ts >=" in filters and "event_ts <" in filters
    log.info("%s check 1 pruning %s: %s", month, "OK" if pruned else "FAIL", filters[:160] or "no BatchScan filters")
    if not pruned:
        failures.append(f"{month}: the events scan has no event_ts range filter")
    reference = load_events.curated_ids(spark, ns).where(F.col("data_month") == month)
    got, want = fingerprint(fixed), fingerprint(reference.select(*fixed.columns))
    same = got == want and got[0] > 0
    log.info("%s check 2 same rows %s: rows %d vs %d", month, "OK" if same else "FAIL", got[0], want[0])
    if not same:
        failures.append(f"{month}: rows differ from the data_month selection ({got} vs {want})")
    return failures


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--dataset", required=True, choices=sorted(config.NAMESPACES))
    args = ap.parse_args()
    spark = config.spark_session("check_month_reconcile_prunes")
    ns = config.namespace(args.dataset)
    try:
        failures = [f for m in MONTHS for f in check_month(spark, ns, m)]
    finally:
        spark.stop()
    for f in failures:
        log.error("FAIL %s", f)
    log.info("%s: %d month(s), %d failure(s)", "PASS" if not failures else "FAIL", len(MONTHS), len(failures))
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
