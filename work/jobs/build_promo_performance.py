"""build_promo_performance.py: rebuild promo_windows and promo_performance from the curated tables.

    spark-submit /home/jovyan/work/jobs/build_promo_performance.py --dataset dev

Reads only lake.<ns>.events, order_lines, products and promotions (at their current snapshots,
recorded in both tables), so a change to the lift rules (decisions/ADR-001, ADR-002) is rebuilt
without reloading the raw exports. build_history.py runs the same step after its reconciliation.
Rerun-safe: both tables are replaced whole.
"""

import argparse
import sys

import config
from common.lake import new_run_id
from common.logs import get_logger, step
from steps import promo_performance

log = get_logger("build_promo_performance")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--dataset", required=True, choices=sorted(config.NAMESPACES))
    args = ap.parse_args()
    ns, run_id = config.namespace(args.dataset), new_run_id()
    log.info("run %s dataset=%s namespace=%s", run_id, args.dataset, ns)
    spark = config.spark_session(f"build_promo_performance_{args.dataset}")
    try:
        with step(log, "promo performance") as s:
            s.update(promo_performance.build(spark, ns, run_id))
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
