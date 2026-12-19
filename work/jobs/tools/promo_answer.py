"""The business answer in numbers, for the client memo (read only).

    spark-submit /home/jovyan/work/jobs/tools/promo_answer.py --dataset history

Reads {ns}.promo_performance (one row per promotion, ADR-001 and ADR-002) and summarises it:
  * totals: promotions, how many with a comparison value, how many earned more net revenue than
    their comparable ordinary windows, the summed lift in net revenue and the discount given;
  * the same split by kind (flash sale, 120 min; Black Friday, 1,440 min) and by category;
  * every promotion's row, sorted by lift in net revenue (the full ranking behind the memo).
Net revenue is already after discount (quantity * unit_price_ghs - discount_ghs), so a positive
lift means the window earned more after its discounts than an ordinary window did.
Writes nothing to the lake: the summary goes to work/reports/promo_answer_<dataset>.json and the
log (console and work/logs/promo_answer.log). Edge cases: promotions with no comparison window
(baseline_windows 0) have NULL lift; they are counted apart, never as gains or losses.
"""

import argparse
import json
import sys
from pathlib import Path
from decimal import Decimal

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))   # work/jobs

import config  # noqa: E402
from common.logs import get_logger  # noqa: E402

log = get_logger("promo_answer")

KIND = "CASE WHEN window_minutes = 1440 THEN 'black_friday' ELSE 'flash_sale' END"
TOTALS = f"""
SELECT {{group}} AS grp,
       count(*)                                              AS promotions,
       count_if(baseline_windows > 0)                         AS with_comparison,
       count_if(lift_net_revenue_ghs > 0)                     AS net_revenue_above_ordinary,
       count_if(lift_net_revenue_ghs <= 0)                    AS net_revenue_not_above,
       sum(net_revenue_ghs)                                   AS net_revenue_ghs,
       sum(base_net_revenue_ghs)                              AS base_net_revenue_ghs,
       sum(lift_net_revenue_ghs)                              AS lift_net_revenue_ghs,
       sum(discount_ghs)                                      AS window_discount_ghs,
       sum(coded_discount_ghs)                                AS coded_discount_ghs,
       sum(lift_orders)                                       AS lift_orders,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY lift_net_revenue_ghs_pct) AS median_lift_net_pct,
       min(lift_net_revenue_ghs_pct)                          AS min_lift_net_pct,
       max(lift_net_revenue_ghs_pct)                          AS max_lift_net_pct
FROM {{table}}
GROUP BY {{group}}
ORDER BY {{group}}
"""
ROWS = """
SELECT promo_code, promo_name, category, date(starts_at) AS day, window_minutes, baseline_windows,
       orders, base_orders, lift_orders_pct, net_revenue_ghs, base_net_revenue_ghs,
       lift_net_revenue_ghs, lift_net_revenue_ghs_pct, discount_ghs, coded_discount_ghs,
       pending_net_revenue_ghs
FROM {table}
ORDER BY lift_net_revenue_ghs DESC NULLS LAST, promo_code
"""


def _plain(row) -> dict:
    """A Row as JSON-safe values: decimals and dates as strings, numbers unchanged."""
    return {k: (str(v) if isinstance(v, Decimal) or hasattr(v, "isoformat") else v)
            for k, v in row.asDict().items()}


def summarise(spark, table: str) -> dict:
    out = {"table": table}
    for name, group in (("all", "'all'"), ("by_kind", KIND), ("by_category", "category")):
        out[name] = [_plain(r) for r in spark.sql(TOTALS.format(group=group, table=table)).collect()]
    out["promotions"] = [_plain(r) for r in spark.sql(ROWS.format(table=table)).collect()]
    out["snapshot"] = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'").first()[0]
    return out


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", required=True, choices=sorted(config.NAMESPACES))
    args = parser.parse_args()
    table = f"{config.CATALOG}.{config.NAMESPACES[args.dataset]}.promo_performance"
    spark = config.spark_session("promo_answer")
    result = summarise(spark, table)
    path = config.REPORT_DIR / f"promo_answer_{args.dataset}.json"
    path.write_text(json.dumps(result, indent=2) + "\n")
    for section in ("all", "by_kind", "by_category"):
        for r in result[section]:
            log.info("%s %s", section, r)
    for r in result["promotions"]:
        log.info("promotion %s", r)
    log.info("snapshot %s; report %s", result["snapshot"], path)
    spark.stop()


if __name__ == "__main__":
    main()
