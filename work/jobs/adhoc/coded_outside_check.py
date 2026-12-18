"""Read-only: coded order lines whose corrected order_ts is outside their promotion's window. Writes nothing.
Usage: spark-submit coded_outside_check.py <dev|history>"""
import sys
sys.path.insert(0, "/home/jovyan/work/jobs")
import config
ns = config.namespace(sys.argv[1]); spark = config.spark_session("coded_outside_check")
spark.sql(f"""CREATE OR REPLACE TEMP VIEW o AS
  SELECT l.*, p.starts_at, p.ends_at, p.window_minutes,
         CASE WHEN l.order_ts < p.starts_at THEN 'before' ELSE 'after' END AS side,
         CASE WHEN l.order_ts < p.starts_at
              THEN (unix_timestamp(p.starts_at) - unix_timestamp(l.order_ts)) / 60.0
              ELSE (unix_timestamp(l.order_ts) - unix_timestamp(p.ends_at)) / 60.0 END AS minutes_out
  FROM {ns}.order_lines l JOIN {ns}.promotions p ON l.promo_code = p.promo_code
  WHERE NOT (l.order_ts >= p.starts_at AND l.order_ts < p.ends_at)""")
show = lambda s: [print("  ", r) for r in spark.sql(s).collect()]
print("BY_SIDE_WINDOW"); show("SELECT window_minutes, side, count(*) n, count(DISTINCT order_id) orders, min(minutes_out) mn, max(minutes_out) mx, percentile(minutes_out, 0.5) med FROM o GROUP BY 1,2 ORDER BY 1,2")
print("MINUTES_OUT_BUCKETS"); show("SELECT side, CASE WHEN minutes_out < 1 THEN '<1' WHEN minutes_out < 5 THEN '1-5' WHEN minutes_out < 30 THEN '5-30' WHEN minutes_out < 60 THEN '30-60' ELSE '60+' END b, count(*) n FROM o GROUP BY 1,2 ORDER BY 1,2")
print("BY_CHANNEL_RULE"); show("SELECT channel, order_ts_rule, count(*) n FROM o GROUP BY 1,2 ORDER BY 3 DESC")
print("BY_STATUS"); show("SELECT status, count(*) n FROM o GROUP BY 1 ORDER BY 2 DESC")
print("RAW_TS_INSIDE_WINDOW"); show("SELECT sum(CASE WHEN order_ts_raw >= starts_at AND order_ts_raw < ends_at THEN 1 ELSE 0 END) raw_inside, count(*) n FROM o")
print("PER_PROMO_TOP"); show("SELECT promo_code, side, count(*) n FROM o GROUP BY 1,2 ORDER BY 3 DESC LIMIT 8")
print("NET_GHS"); show("SELECT cast(sum(quantity*unit_price_ghs-discount_ghs) AS decimal(18,2)) net, cast(sum(discount_ghs) AS decimal(18,2)) disc FROM o")
print("SAMPLE"); show("SELECT promo_code, order_id, line_no, channel, order_ts, order_ts_raw, order_ts_rule, starts_at, ends_at, minutes_out FROM o ORDER BY minutes_out DESC LIMIT 3")
