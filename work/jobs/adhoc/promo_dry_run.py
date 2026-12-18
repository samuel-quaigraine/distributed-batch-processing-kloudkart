"""Read-only dry run of step 5: compute and check promo_windows and promo_performance, write nothing.

Usage: spark-submit promo_dry_run.py <dev|history>
Prints the summary, skip reasons, one line per promotion, and the ADR-001 sensitivity: the net
revenue lift (%) under the headline, the analyst's rule (returns included) and delivered only.
"""
import sys
import time
sys.path.insert(0, "/home/jovyan/work/jobs")
import config
from pyspark.sql import functions as F
from steps import promo_performance as pp

ns = config.namespace(sys.argv[1])
spark = config.spark_session("promo_dry_run")
t0 = time.perf_counter()
res = pp.compute(spark, ns)
w = res["windows"].cache()
perf = res["perf"]
print(f"COMPUTE {time.perf_counter() - t0:.1f}s (4 CPU / 6 GB, includes the checks)")
print("SUMMARY", res["summary"])
print("WINDOW_ROWS", w.count(), "| used comparison", w.where("used AND weeks_before > 0").count())
print("WEEKS_BACK_OF_USED", sorted((r.weeks_before, r.n) for r in
      w.where("used AND weeks_before > 0").groupBy("weeks_before").agg(F.count("*").alias("n")).collect()))
print("LOW_TRAFFIC_DAYS", sorted({str(r.window_start.date()) for r in w.where("skip_reason = 'LOW_TRAFFIC'").collect()}))
cols = ["promo_code", "category", "baseline_windows", "views", "base_views", "lift_views_pct", "orders", "base_orders",
        "lift_orders_pct", "net_revenue_ghs", "base_net_revenue_ghs", "lift_net_revenue_ghs", "lift_net_revenue_ghs_pct",
        "coded_discount_ghs", "coded_lines_outside_window"]
print("PERF " + " | ".join(cols))
for r in perf.orderBy("starts_at").collect():
    print("   " + " | ".join(str(r[c]) for c in cols))

# ADR-001 sensitivity: lift of net revenue (%) under three definitions, from the used windows.
alt = (w.where("used").withColumn("delivered_only", F.col("net_revenue_ghs") - F.col("pending_net_revenue_ghs"))
       .groupBy("promo_code").agg(
           *[F.first(F.when(F.col("weeks_before") == 0, F.col(c)), ignorenulls=True).alias(f"own_{c}")
             for c in ("net_revenue_ghs", "net_revenue_incl_returns_ghs", "delivered_only")],
           *[F.median(F.when(F.col("weeks_before") > 0, F.col(c))).alias(f"base_{c}")
             for c in ("net_revenue_ghs", "net_revenue_incl_returns_ghs", "delivered_only")]))
for c in ("net_revenue_ghs", "net_revenue_incl_returns_ghs", "delivered_only"):
    alt = alt.withColumn(f"pct_{c}", F.when(F.col(f"base_{c}") != 0,
                         F.round(100 * (F.col(f"own_{c}") - F.col(f"base_{c}")) / F.col(f"base_{c}"), 1)))
rows = alt.where("pct_net_revenue_ghs IS NOT NULL").collect()
sign = lambda x: (x > 0) - (x < 0)
for c in ("net_revenue_incl_returns_ghs", "delivered_only"):
    rows = [r for r in alt.where("pct_net_revenue_ghs IS NOT NULL").collect() if r[f"pct_{c}"] is not None]
    diffs = sorted(abs(r[f"pct_{c}"] - r["pct_net_revenue_ghs"]) for r in rows)
    flips = [r.promo_code for r in rows if sign(r[f"pct_{c}"]) != sign(r["pct_net_revenue_ghs"])]
    print(f"SENSITIVITY {c}: promotions {len(rows)}, |diff in lift % points| median {diffs[len(diffs)//2]:.1f} "
          f"max {diffs[-1]:.1f}; sign flips {flips}")
tot = perf.agg(*[F.sum(c).alias(c) for c in ("net_revenue_ghs", "lift_net_revenue_ghs", "coded_discount_ghs",
                                              "coded_net_revenue_ghs", "coded_lines")]).first()
print("TOTALS (all promotions; lift sums only promotions with a comparison)", tot.asDict())
