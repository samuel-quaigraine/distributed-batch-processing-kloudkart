"""build_promo_net_effect.py: the improvement beyond the brief, {ns}.promo_net_effect (improvement.md).

    spark-submit /home/jovyan/work/jobs/build_promo_net_effect.py --dataset history [--dry-run]

Does each promotion's gain survive outside its 2-hour window? Reads promo_windows (current
snapshot), the order_lines snapshot it was computed from, promo_performance, promotions and
products; rules in steps/promo_net_effect.py. Run it after build_promo_performance.py or a rebuild.
--dry-run computes and checks without writing (read only). Both modes log a summary and write
work/reports/promo_net_effect_<dataset>.json (aggregates of the rows with span_status OK).
Rerun-safe: the table is replaced whole in one commit.
"""

import argparse
import json
import statistics
import sys
from datetime import date
from decimal import Decimal

import config
from common.lake import new_run_id
from common.logs import get_logger, step
from steps import promo_net_effect

log = get_logger("build_promo_net_effect")


def summarise(rows: list) -> dict:
    """Aggregates over the OK rows, overall and by category: what the memo and improvement.md quote."""
    def agg(rs: list) -> dict:
        window, kept5 = sum(r.window_lift_ghs for r in rs), sum(r.lift_5_days_ghs for r in rs)
        margins = [r.break_even_margin_pct for r in rs if r.break_even_margin_pct is not None]
        return {"promotions": len(rs), "window_lift_ghs": str(window), "lift_5_days_ghs": str(kept5),
                "kept_pct_of_total": str(round(Decimal(100) * kept5 / window, 1)) if window else None,
                "lift_5_days_below_0": sum(r.lift_5_days_ghs < 0 for r in rs),
                "kept_under_50_pct": sum(r.kept_pct is not None and r.kept_pct < 50 for r in rs),
                "day_before_below_ordinary": sum(r.lift_day_before_ghs < 0 for r in rs),
                "3_days_after_below_ordinary": sum(r.lift_3_days_after_ghs < 0 for r in rs),
                "lift_day_before_ghs": str(sum(r.lift_day_before_ghs for r in rs)),
                "lift_3_days_after_ghs": str(sum(r.lift_3_days_after_ghs for r in rs)),
                "break_even_margin_pct_median": str(statistics.median(margins)) if margins else None,
                "break_even_margin_pct_max": str(max(margins)) if margins else None}
    ok = [r for r in rows if r.span_status == "OK"]
    out = {"all_ok": agg(ok), "by_category": {}}
    for cat in sorted({r.category for r in ok}):
        out["by_category"][cat] = agg([r for r in ok if r.category == cat])
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--dataset", required=True, choices=sorted(config.NAMESPACES))
    ap.add_argument("--dry-run", action="store_true", help="compute and check only; write nothing to the lake")
    args = ap.parse_args()
    ns, run_id = config.namespace(args.dataset), new_run_id()
    bounds = (date.fromisoformat(config.HISTORY_START), date.fromisoformat(config.HISTORY_END_EXCLUSIVE))
    log.info("run %s dataset=%s namespace=%s dry_run=%s", run_id, args.dataset, ns, args.dry_run)
    spark = config.spark_session(f"build_promo_net_effect_{args.dataset}")
    try:
        with step(log, "promo net effect") as s:
            if args.dry_run:
                result = promo_net_effect.compute(spark, ns, *bounds)
                summary, rows = result["summary"], result["rows"]
            else:
                summary = promo_net_effect.build(spark, ns, run_id, *bounds)
                rows = spark.table(f"{ns}.promo_net_effect").collect()
            s.update(summary)
        report = {"run_id": run_id, "dry_run": args.dry_run, **summary, **summarise(rows),
                  "rows": [{k: (str(v) if isinstance(v, (Decimal, date)) else v) for k, v in r.asDict().items()}
                           for r in rows]}
        path = config.REPORT_DIR / f"promo_net_effect_{args.dataset}.json"
        path.write_text(json.dumps(report, indent=2) + "\n")
        log.info("all OK promotions %s", report["all_ok"])
        for cat, v in report["by_category"].items():
            log.info("category %s %s", cat, v)
        log.info("report %s", path)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
