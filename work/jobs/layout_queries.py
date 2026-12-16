"""Layout experiment, step 2: time Adwoa's and Module 5B's queries on each events layout (read only).

    spark-submit /home/jovyan/work/jobs/layout_queries.py --dataset dev|history [--runs 4]

Reads the curated events table ("base") and the copies built by layout_variants.py; writes only
work/reports/layout_queries_<dataset>.json and its log. Each copy differs from base in one choice
(partitioning by day, snappy compression, about 12 files per month).

Queries (the readers in ADR-004):
  q1_90d_day_category  Adwoa after the mid-lab change: last 90 days by day, category and event type
  q2_promo_windows     Adwoa today: one promotion's own window plus its comparison windows (promo_windows)
  q3_one_month         a month read (the month reprocess, 5B reading one month)
  q4_full_by_month     a full read by month, with a value column (5B reading everything)

Measured per run: wall seconds around collect() (an action); bytes read = input bytes of the run's
stages (only the columns the query needs); files read and their total size = the Iceberg scan metrics
"number of result data files" and "total data file size (bytes)" of the run's query; all from the
Spark UI REST API of this application. Run 1 is reported as cold, runs 2+ as warm (median). The
order of the layouts rotates per run, so no layout always runs first. Every layout must return the
same rows for a query (same row count and hash), or the script fails: layout may change speed only.
Pinned limits: Spark 4 CPU / 6 GB.
"""

import argparse
import json
import statistics
import sys
import time
import urllib.request
from pathlib import Path

from pyspark.sql import SparkSession

import config
from common.logs import get_logger
from layout_variants import layout_ns, variants

log = get_logger("layout_queries")
REPORT_DIR = Path(__file__).resolve().parents[1] / "reports"
LAST_DAYS = 90                 # the brief's "last 90 days" (context/lab_brief.md line 30)
MONTH = "2026-03"              # a full month inside both datasets


def queries(spark: SparkSession, ns: str) -> dict[str, str]:
    end = config.HISTORY_END_EXCLUSIVE
    start90 = spark.sql(f"SELECT CAST(TIMESTAMP '{end}' - INTERVAL {LAST_DAYS} DAYS AS STRING) s").first().s
    promo = spark.sql(f"SELECT promo_code FROM {ns}.promo_windows WHERE weeks_before = 0 "
                      f"ORDER BY window_start DESC, promo_code LIMIT 1").first().promo_code
    wins = spark.sql(f"SELECT window_start, window_end FROM {ns}.promo_windows "
                     f"WHERE promo_code = '{promo}' ORDER BY weeks_before").collect()
    ranges = " OR ".join(f"(event_ts >= TIMESTAMP '{w.window_start}' AND event_ts < TIMESTAMP '{w.window_end}')"
                         for w in wins)
    m0 = f"{MONTH}-01 00:00:00"
    return {
        "q1_90d_day_category":
            f"SELECT to_date(e.event_ts) AS d, p.category, e.event_type, count(*) AS n FROM {{t}} e "
            f"JOIN {ns}.products p ON p.product_id = e.product_id "
            f"WHERE e.event_ts >= TIMESTAMP '{start90}' AND e.event_ts < TIMESTAMP '{end}' GROUP BY 1, 2, 3",
        "q2_promo_windows":
            f"SELECT event_type, count(*) AS n FROM {{t}} WHERE {ranges} GROUP BY event_type",
        "q3_one_month":
            f"SELECT event_type, count(*) AS n FROM {{t}} WHERE event_ts >= TIMESTAMP '{m0}' "
            f"AND event_ts < TIMESTAMP '{m0}' + INTERVAL 1 MONTH GROUP BY event_type",
        "q4_full_by_month":
            "SELECT date_format(event_ts, 'yyyy-MM') AS m, count(*) AS n, sum(price_pesewas) AS v "
            "FROM {t} GROUP BY 1",
    }, {"promo_code": promo, "windows": len(wins), "start_90d": start90, "month": MONTH}


def rest(spark: SparkSession, path: str):
    url = f"{spark.sparkContext.uiWebUrl}/api/v1/applications/{spark.sparkContext.applicationId}/{path}"
    with urllib.request.urlopen(url, timeout=30) as r:      # the driver's own UI, inside the container
        return json.load(r)


def run_metrics(spark: SparkSession, group: str) -> dict:
    """Input bytes of the group's stages and the Iceberg scan metrics of its SQL query."""
    spark.sparkContext._jsc.sc().listenerBus().waitUntilEmpty()
    jobs = [j for j in rest(spark, "jobs") if j.get("jobGroup") == group]
    job_ids, stage_ids = {j["jobId"] for j in jobs}, {s for j in jobs for s in j["stageIds"]}
    in_bytes = sum(s["inputBytes"] for s in rest(spark, "stages") if s["stageId"] in stage_ids)
    scans = []
    for q in rest(spark, "sql?details=true&planDescription=false&length=10000"):
        if job_ids & set(q.get("successJobIds", []) + q.get("failedJobIds", [])):
            scans += [{m["name"]: m["value"] for m in n.get("metrics", [])}
                      for n in q.get("nodes", []) if n.get("nodeName", "").startswith("BatchScan")]
    def total(name: str) -> int:   # Iceberg scan metric names, Iceberg 1.11.0 on Spark 4.1.2
        return sum(int(str(s[name]).replace(",", "")) for s in scans if name in s)
    return {"input_bytes": in_bytes, "files_read": total("number of result data files"),
            "file_bytes": total("total data file size (bytes)"), "scan_metrics": scans}


def answer_hash(rows) -> tuple[int, int]:
    return len(rows), hash(tuple(sorted(tuple(map(str, r)) for r in rows)))


def measure(spark: SparkSession, tables: dict[str, str], qs: dict[str, str], runs: int) -> dict:
    results = {name: {q: [] for q in qs} for name in tables}
    answers: dict[str, dict[str, tuple]] = {q: {} for q in qs}
    names = list(tables)
    for k in range(runs):
        for name in names[k % len(names):] + names[:k % len(names)]:     # rotate the order per run
            for q, sql in qs.items():
                group = f"{name}|{q}|{k}"
                spark.sparkContext.setJobGroup(group, group)
                t0 = time.perf_counter()
                rows = spark.sql(sql.format(t=tables[name])).collect()
                wall = time.perf_counter() - t0
                answers[q].setdefault(name, answer_hash(rows))
                results[name][q].append({"run": k + 1, "wall_s": round(wall, 2), **run_metrics(spark, group)})
                log.info("run %d %s %s %.2fs rows=%d", k + 1, name, q, wall, len(rows))
    return {"runs": results, "answers": answers}


def summary(results: dict) -> list[dict]:
    out = []
    for name, per_q in results.items():
        for q, rs in per_q.items():
            warm = [r["wall_s"] for r in rs[1:]] or [rs[0]["wall_s"]]
            out.append({"layout": name, "query": q, "cold_s": rs[0]["wall_s"],
                        "warm_median_s": round(statistics.median(warm), 2), "warm_max_s": max(warm),
                        "files_read": rs[-1]["files_read"], "file_mb": round(rs[-1]["file_bytes"] / 2**20, 1),
                        "mb_read": round(rs[-1]["input_bytes"] / 2**20, 1)})
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--dataset", required=True, choices=["dev", "history"])
    ap.add_argument("--runs", type=int, default=4, help="1 cold + (runs-1) warm; default 4")
    args = ap.parse_args()
    ns = config.namespace(args.dataset)
    tables = {"base": f"{ns}.events", **{n: f"{layout_ns(args.dataset)}.events_{n}" for n in variants(1)}}
    spark = config.spark_session(f"layout_queries_{args.dataset}")
    try:
        qs, params = queries(spark, ns)
        measured = measure(spark, tables, qs, args.runs)
        files = {n: spark.sql(f"SELECT count(*) c FROM {t}.files").first().c for n, t in tables.items()}
    finally:
        spark.stop()
    differ = [q for q, a in measured["answers"].items() if len(set(a.values())) != 1]
    rows = summary(measured["runs"])
    report = {"dataset": args.dataset, "cpus": 4, "mem_gb": 6, "runs": args.runs, "params": params,
              "tables": tables, "table_files": files, "summary": rows, "answers_differ": differ, **measured}
    out = REPORT_DIR / f"layout_queries_{args.dataset}.json"
    out.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    for r in rows:
        log.info("SUMMARY %-6s %-20s cold %6.2fs warm median %6.2fs max %6.2fs files %5d file MB %8.1f read MB %8.1f",
                 r["layout"], r["query"], r["cold_s"], r["warm_median_s"], r["warm_max_s"], r["files_read"],
                 r["file_mb"], r["mb_read"])
    log.info("%s: answers differ between layouts for %s; report %s",
             "FAIL" if differ else "PASS", differ or "no query", out)
    return 1 if differ else 0


if __name__ == "__main__":
    sys.exit(main())
