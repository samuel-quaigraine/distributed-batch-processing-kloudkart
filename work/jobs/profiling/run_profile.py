"""Phase 1 profiling: every raw source, every hypothesis H1-H8, one JSON result.

Run inside the spark container (read only on the data):
    spark-submit /home/jovyan/work/jobs/profiling/run_profile.py --dataset dev
    spark-submit /home/jovyan/work/jobs/profiling/run_profile.py --dataset history
Writes work/reports/profile_<dataset>.json after each section, so a failure
keeps the sections already done. Optional --only to rerun some sections.
"""

import argparse
import json
import sys
from collections import defaultdict
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE.parent)]

import config  # noqa: E402
import readers  # noqa: E402
import checks_followup  # noqa: E402
from checks_clickstream import overlap, profile_platform, with_ts  # noqa: E402
from checks_orders import profile_orders  # noqa: E402
from checks_reference import (parse_promotions, profile_corrections,  # noqa: E402
                              profile_products, profile_promotions, promo_vs_traffic)
from common.logs import get_logger, step  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

SECTIONS = ("products", "promotions", "orders", "corrections",
            "click_old", "click_new", "overlap", "promo_traffic", "followup")


def peak_offsets(cells: list[dict]) -> dict:
    """Per platform: how often the busiest hour sits at each offset from the window start."""
    best = {}
    for c in cells:
        k = (c["promo_code"], c["platform"])
        if k not in best or c["count"] > best[k]["count"]:
            best[k] = c
    hist = defaultdict(lambda: defaultdict(int))
    for (_, platform), c in best.items():
        hist[platform][c["hour_offset"]] += 1
    return {p: dict(sorted(h.items())) for p, h in hist.items()}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", required=True, choices=["dev", "history"])
    ap.add_argument("--only", nargs="*", choices=SECTIONS)
    args = ap.parse_args()
    chosen = args.only or SECTIONS
    log = get_logger(f"profile_{args.dataset}")
    out_path = config.REPORT_DIR / f"profile_{args.dataset}.json"
    result = json.loads(out_path.read_text()) if args.only and out_path.exists() else {}

    spark = config.spark_session(f"phase1_profile_{args.dataset}")
    spark.sparkContext.setLogLevel("WARN")
    root = config.dataset_dir(args.dataset)
    products = readers.products(spark, root)
    promos = parse_promotions(readers.promotions(spark, root))
    orders = readers.orders(spark, root)
    old = readers.clickstream(spark, root, "old")
    new = readers.clickstream(spark, root, "new")
    order_ids = orders.select("order_id").distinct()

    runs = {
        "products": lambda: profile_products(products),
        "promotions": lambda: profile_promotions(promos, products),
        "orders": lambda: profile_orders(orders, products, promos),
        "corrections": lambda: profile_corrections(readers.corrections(spark, root), orders),
        "click_old": lambda: profile_platform(old, "old", products, order_ids),
        "click_new": lambda: profile_platform(new, "new", products, order_ids),
        "overlap": lambda: overlap(old, new),
        "promo_traffic": lambda: _promo_traffic(old, new, promos),
        "followup": lambda: checks_followup.run(old, new, orders, promos,
                                                readers.corrections(spark, root)),
    }
    for name in chosen:
        with step(log, f"{args.dataset}:{name}"):
            result[name] = runs[name]()
        config.REPORT_DIR.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(result, indent=1, default=str))
    log.info("wrote %s", out_path)
    spark.stop()
    return 0


def _promo_traffic(old, new, promos) -> dict:
    events = (with_ts(old).select("ts", "event_type").withColumn("platform", F.lit("old"))
              .unionByName(with_ts(new).select("ts", "event_type")
                           .withColumn("platform", F.lit("new"))))
    cells = promo_vs_traffic(events, promos)
    return {"peak_hour_offset_histogram": peak_offsets(cells), "cells": cells}


if __name__ == "__main__":
    sys.exit(main())
