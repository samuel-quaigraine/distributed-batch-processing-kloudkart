"""Read-only: how far apart a promotion's ordinary comparison windows are (evidence/phase7_noise_probe_history.txt)."""
import sys
sys.path.insert(0, "/home/jovyan/work/jobs")
import config
spark = config.spark_session("noise_probe")
spark.sql("""
WITH w AS (SELECT promo_code, weeks_before, net_revenue_ghs n FROM lake.kk.promo_windows WHERE used),
c AS (SELECT promo_code, min(n) lo, max(n) hi, percentile_cont(0.5) WITHIN GROUP (ORDER BY n) med
      FROM w WHERE weeks_before > 0 GROUP BY promo_code),
p AS (SELECT promo_code, n FROM w WHERE weeks_before = 0)
SELECT count(*) promos, min(p.n / c.hi) min_ratio_to_best_ordinary,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY (c.hi - c.lo) / c.med) median_spread_of_ordinary,
       max((c.hi - c.lo) / c.med) max_spread_of_ordinary
FROM p JOIN c USING (promo_code)""").show(truncate=False)
spark.stop()
