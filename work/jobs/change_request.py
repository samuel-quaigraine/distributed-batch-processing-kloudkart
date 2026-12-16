"""Apply the mid-lab change to the existing curated tables (Phase 5), metadata only.

WRITES TO THE LAKE (table metadata, no data files): the student runs it.

    spark-submit /home/jovyan/work/jobs/change_request.py --dataset dev|history

  1 events: partitioned by day from now on (REPLACE PARTITION FIELD months -> days); older files kept
  2 order_lines: new column correction_reason (Finance's reason), NULL until corrections next run
Safe to run twice: each change is skipped when already there. Prove it with
work/tests/check_change_request.py (capture before, after-alter after).
"""

import argparse
import sys

import config
from common.lake import ensure_table
from common.logs import get_logger, step
from steps import change_request

log = get_logger("change_request")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--dataset", required=True, choices=sorted(config.NAMESPACES))
    args = ap.parse_args()
    ns = config.namespace(args.dataset)
    spark = config.spark_session(f"change_request_{args.dataset}")
    try:
        with step(log, "events partition by day") as s:
            ensure_table(spark, ns, "events")
            s["changed"] = change_request.partition_events_by_day(spark, ns)
            s["partitioning"] = change_request.partitioning(spark, f"{ns}.events")
        with step(log, "order_lines correction_reason") as s:
            ensure_table(spark, ns, "order_lines")
            s["changed"] = change_request.add_correction_reason(spark, ns)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
