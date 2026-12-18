"""Read-only: corrections per promotion (F-03) and the outage-day skip (F-06) from the built tables. Writes nothing.
Usage: spark-submit step5_findings_check.py <dev|history>"""
import sys
sys.path.insert(0, "/home/jovyan/work/jobs")
import config
ns = config.namespace(sys.argv[1]); spark = config.spark_session("step5_findings_check")
show = lambda s: [print("  ", r) for r in spark.sql(s).collect()]
print("CORRECTIONS_BY_PROMO (applied lines, discount added, status of the line, line inside its window by event time)")
show(f"""SELECT l.promo_code, p.starts_at, count(*) lines, sum(c.discount_change_ghs) added,
           sum(CASE WHEN l.status IN ('delivered','pending') THEN c.discount_change_ghs ELSE 0 END) added_counted,
           sum(CASE WHEN l.order_ts >= p.starts_at AND l.order_ts < p.ends_at THEN 1 ELSE 0 END) in_window
         FROM {ns}.corrections_applied c JOIN {ns}.order_lines l USING (order_id, line_no)
         LEFT JOIN {ns}.promotions p ON l.promo_code = p.promo_code GROUP BY 1, 2 ORDER BY 2""")
print("LOW_TRAFFIC_SKIPS"); show(f"SELECT promo_code, weeks_before, window_start, day_events, day_median_15d FROM {ns}.promo_windows WHERE skip_reason = 'LOW_TRAFFIC'")
print("FEB_2026_COMPARISONS (F-05 days 2026-02-09..13)"); show(f"""SELECT promo_code, weeks_before, window_start, used, skip_reason FROM {ns}.promo_windows
  WHERE to_date(window_start) BETWEEN DATE'2026-02-09' AND DATE'2026-02-13'""")
print("PERF_MARCH_2026"); show(f"""SELECT promo_code, discount_ghs, coded_discount_ghs, net_revenue_ghs, lift_net_revenue_ghs, lift_net_revenue_ghs_pct
  FROM {ns}.promo_performance WHERE starts_at >= '2026-03-01' AND starts_at < '2026-04-01' ORDER BY starts_at""")
