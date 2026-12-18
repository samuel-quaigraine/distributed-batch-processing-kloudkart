"""Read-only facts for the step-5 ADRs (promotion lift). Writes nothing.

Usage: spark-submit promo_inputs_check.py <dev|history>
Prints: promotion window alignment, categories, weekday, overlaps; events per day against the
centred 15-day median (same rule as profiling/helpers.daily_gaps); line status shares; coded
lines inside / outside their own window by corrected order_ts; how many of the 8 same-weekday
candidates per promotion fall on a day with another promotion.
"""
import sys
sys.path.insert(0, "/home/jovyan/work/jobs")
import datetime as dt
import config

ns = config.namespace(sys.argv[1])
spark = config.spark_session("promo_inputs_check")
q = lambda s: spark.sql(s).collect()

promos = q(f"""SELECT promo_code, category, starts_at, ends_at, window_minutes,
                      date_format(starts_at, 'E') AS dow FROM {ns}.promotions ORDER BY starts_at""")
print("PROMOS", len(promos), "| not on a whole minute",
      sum(1 for p in promos if p.starts_at.second or p.ends_at.second),
      "| not on the hour", sum(1 for p in promos if p.starts_at.minute))
print("PROMO_WINDOW_MINUTES", sorted({p.window_minutes for p in promos}))
print("PROMO_CATEGORIES", sorted({p.category for p in promos}))
print("PRODUCT_CATEGORIES", [r[0] for r in q(f"SELECT DISTINCT category FROM {ns}.products ORDER BY 1")])
print("PROMO_DOW", sorted({(p.dow, sum(1 for x in promos if x.dow == p.dow)) for p in promos}))
print("PROMO_START_HOURS", sorted({p.starts_at.hour for p in promos}))
days = {}
for p in promos:
    days.setdefault(p.starts_at.date(), []).append(p.promo_code)
print("DAYS_WITH_2PLUS_PROMOS", {str(d): c for d, c in days.items() if len(c) > 1})
for p in promos:
    if p.window_minutes != 120:
        print("   LONG_WINDOW", p.promo_code, p.category, p.starts_at, p.ends_at, p.dow)

daily = {r.d: r.n for r in q(f"SELECT to_date(event_ts) AS d, count(*) AS n FROM {ns}.events GROUP BY 1")}
start, end = min(daily), max(daily)
series = [start + dt.timedelta(i) for i in range((end - start).days + 1)]
ratios = []
for i, d in enumerate(series):
    win = sorted(daily.get(x, 0) for x in series[max(0, i - 7): i + 8])
    med = win[len(win) // 2]
    ratios.append((daily.get(d, 0) / med if med else 0.0, d, daily.get(d, 0), med))
ratios.sort()
print("DAYS", len(series), "| lowest 12 ratios to the centred 15-day median:")
for r, d, n, med in ratios[:12]:
    print(f"   {d} {d:%a} events={n} median15={med} ratio={r:.3f}")
cuts = [0.3, 0.5, 0.6, 0.7, 0.8, 0.9]
print("DAYS_BELOW", {c: sum(1 for r in ratios if r[0] < c) for c in cuts})
print("HIGHEST 5 ratios:", [(str(d), round(r, 3)) for r, d, n, med in ratios[-5:]])

print("STATUS_SHARE", q(f"""SELECT status, count(*) AS lines,
        round(100 * count(*) / sum(count(*)) OVER (), 2) AS pct,
        cast(sum(quantity * unit_price_ghs - discount_ghs) AS decimal(18,2)) AS net
        FROM {ns}.order_lines GROUP BY status ORDER BY lines DESC"""))
print("CODED_LINES_BY_WINDOW", q(f"""SELECT p.window_minutes,
        sum(CASE WHEN l.order_ts >= p.starts_at AND l.order_ts < p.ends_at THEN 1 ELSE 0 END) AS inside,
        sum(CASE WHEN l.order_ts >= p.starts_at AND l.order_ts < p.ends_at THEN 0 ELSE 1 END) AS outside,
        sum(CASE WHEN p.category <> 'ALL' AND pr.category <> p.category THEN 1 ELSE 0 END) AS other_category
        FROM {ns}.order_lines l JOIN {ns}.promotions p ON l.promo_code = p.promo_code
        JOIN {ns}.products pr ON l.product_id = pr.product_id GROUP BY 1"""))

promo_days = set(days)
bf = [p for p in promos if p.window_minutes == 1440]
hist_start = dt.date.fromisoformat(config.HISTORY_START)
outage = {dt.date(2025, 7, 12), dt.date(2025, 7, 13)}
clean_counts = {}
for p in promos:
    d0, clean = p.starts_at.date(), 0
    reasons = []
    for k in range(1, 9):
        d = d0 - dt.timedelta(weeks=k)
        bfw = any(b.starts_at.date() - dt.timedelta(days=4) <= d <= b.starts_at.date() + dt.timedelta(days=3)
                  for b in bf)
        r = ("BEFORE_HISTORY" if d < hist_start else "OUTAGE" if d in outage else
             "OTHER_PROMOTION" if d in promo_days else "BLACK_FRIDAY_WEEK" if bfw else None)
        reasons.append(r)
        if r is None and clean < 4:
            clean += 1
    clean_counts[p.promo_code] = (clean, reasons)
print("CLEAN_IN_8_WEEKS (before the low-traffic rule)", sorted({c for c, _ in clean_counts.values()}),
      "| promos with < 4:", {k: v[0] for k, v in clean_counts.items() if v[0] < 4})
weeks_needed = []
for code, (c, reasons) in clean_counts.items():
    got, k = 0, 0
    for k, r in enumerate(reasons, 1):
        got += r is None
        if got == 4:
            break
    weeks_needed.append(k if got == 4 else None)
print("WEEKS_BACK_NEEDED_FOR_4", sorted((w or 99) for w in weeks_needed))
