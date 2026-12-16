"""reconcile_report.py: one HTML page of the row reconciliation (the reconcile-rows skill's report).

    spark-submit /home/jovyan/work/jobs/reconcile_report.py --dataset history --log <full rebuild log>

Read only. Reads {ns}.reconciliation (every run recorded, an audit log) and the full rebuild's build
log for the run-level checks that the table does not hold (row ids, gate mismatches, corrections
before/after totals). The page shows, for the latest full rebuild: the stage table (raw -> kept,
with each drop's reason), every balance unit (events per source and month, order lines per export
file, reference and corrections in total), the row-id checks, and every run recorded, with its kind
(full rebuild, partial --from-step, single month) derived from its rows.
Writes work/reports/reconcile_report_<dataset>.html (the host copies it to reports/reconcile_report.html).
"""

import argparse
import ast
import html
import json
import re
import sys
from pathlib import Path

import config
from common.logs import get_logger

log = get_logger("reconcile_report")

CSS = """body{font-family:system-ui,sans-serif;margin:2rem auto;max-width:1100px;color:#1d2329;line-height:1.45}
h1{font-size:1.6rem;margin-bottom:.2rem}h2{font-size:1.2rem;margin-top:2rem;border-bottom:1px solid #d6dbe0;padding-bottom:.3rem}
.sub{color:#5a6570}.tiles{display:flex;gap:1rem;flex-wrap:wrap;margin:1.2rem 0}
.tile{border:1px solid #d6dbe0;border-radius:8px;padding:.7rem 1rem;min-width:150px}
.tile b{display:block;font-size:1.4rem}.ok{color:#1b7f3b}.bad{color:#b42318}
table{border-collapse:collapse;width:100%;font-size:.9rem;margin:.6rem 0}
th,td{border-bottom:1px solid #e6e9ec;padding:.35rem .5rem;text-align:right}
th{background:#f4f6f8}td:first-child,th:first-child,td.l{text-align:left}code{font-size:.85rem}"""


def runs(spark, ns: str) -> list[dict]:
    rows = spark.sql(f"""SELECT run_id, min(checked_at) checked_at, count(*) n,
                         sum(CASE WHEN balance_ok THEN 0 ELSE 1 END) unbalanced,
                         sum(CASE WHEN source_file IS NOT NULL THEN 1 ELSE 0 END) per_file,
                         sum(CASE WHEN source = 'products' THEN 1 ELSE 0 END) reference,
                         concat_ws(',', sort_array(collect_set(data_month))) months
                         FROM {ns}.reconciliation GROUP BY run_id ORDER BY run_id""").collect()
    out = []
    for r in rows:
        kind = ("full or --from-step (all units)" if r.per_file else
                f"single month {r.months.split(',')[0]}" if r.months else "other")
        out.append({**r.asDict(), "kind": kind})
    return out


def balance(spark, ns: str, run_id: str) -> list[dict]:
    return [r.asDict() for r in spark.sql(
        f"SELECT source, data_month, source_file, raw_rows, curated_rows, rejected_rows, rejected_by_reason, "
        f"balance_ok FROM {ns}.reconciliation WHERE run_id = '{run_id}' "
        f"ORDER BY source, coalesce(source_file, ''), coalesce(data_month, '')").collect()]


def log_checks(log: Path, run_id: str) -> dict:
    """Row ids, gate mismatches and corrections totals from the full rebuild's log lines."""
    text = log.read_text(encoding="utf-8")
    if run_id not in text:
        raise SystemExit(f"{log} is not the log of run {run_id}")
    if "'full_rebuild': True" not in text:
        raise SystemExit(f"{log} is not the log of a full rebuild (no --from-step, no --month)")
    ids = re.search(r"gate mismatches (.+?); row ids (\{.*\})$", text, re.MULTILINE)
    totals = re.search(r"corrections before (\{.*?\}) after (\{.*?\})$", text, re.MULTILINE)
    if not (ids and totals):
        raise SystemExit(f"{log}: row-id or corrections lines not found")
    return {"gate": ids.group(1), "ids": ast.literal_eval(ids.group(2)),
            "before": ast.literal_eval(totals.group(1)), "after": ast.literal_eval(totals.group(2))}


def stages(rows: list[dict]) -> list[tuple]:
    """(stage, rows, delta, reason) from the balance rows: raw, then each reason's drop."""
    out = []
    for label, sources in (("Events", ("events_old", "events_new")), ("Order lines", ("order_lines",)),
                           ("Finance corrections", ("corrections",)), ("Products", ("products",)),
                           ("Promotions", ("promotions",))):
        part = [r for r in rows if r["source"] in sources]
        raw = sum(r["raw_rows"] for r in part)
        out.append((f"{label}, raw", raw, "", ""))
        reasons: dict = {}
        for r in part:
            for code, n in json.loads(r["rejected_by_reason"]).items():
                reasons[code] = reasons.get(code, 0) + n
        for code, n in sorted(reasons.items(), key=lambda kv: -kv[1]):
            raw -= n
            out.append((f"{label} after {code}", raw, -n, code))
        kept = sum(r["curated_rows"] for r in part)
        out.append((f"{label} kept (curated)", kept, "", "balances" if kept == raw else "DOES NOT BALANCE"))
    return out


def table(head: list[str], body: list[list]) -> str:
    def cell(v):
        text = f"{v:,}" if isinstance(v, int) and not isinstance(v, bool) else html.escape(str(v))
        cls = ' class="ok"' if v is True or v == "balances" else ' class="bad"' if v is False else ""
        return f"<td{cls}>{text}</td>"
    rows = "".join("<tr>" + "".join(cell(v) for v in r) + "</tr>" for r in body)
    return f"<table><tr>{''.join(f'<th>{html.escape(h)}</th>' for h in head)}</tr>{rows}</table>"


def page(ds: str, ns: str, run_id: str, rows: list[dict], checks: dict, all_runs: list[dict]) -> str:
    bad = [r for r in rows if not r["balance_ok"]]
    id_bad = {f"{k}.{kk}": v for k, c in checks["ids"].items() for kk, v in c.items() if v}
    tiles = "".join(f'<div class="tile">{k}<b class="{c}">{v}</b></div>' for k, v, c in (
        ("balance units", len(rows), ""), ("unbalanced", len(bad), "bad" if bad else "ok"),
        ("row-id problems", len(id_bad), "bad" if id_bad else "ok"), ("gate mismatches", checks["gate"], "ok" if checks["gate"] == "none" else "bad"),
        ("runs recorded", len(all_runs), "")))
    ev = [[r["source"], r["data_month"], r["raw_rows"], r["curated_rows"], r["rejected_rows"],
           r["rejected_by_reason"], r["balance_ok"]] for r in rows if r["source"].startswith("events")]
    ol = [[r["source_file"].split("/")[-2], r["raw_rows"], r["curated_rows"], r["rejected_rows"],
           r["rejected_by_reason"], r["balance_ok"]] for r in rows if r["source"] == "order_lines"]
    other = [[r["source"], r["raw_rows"], r["curated_rows"], r["rejected_rows"], r["rejected_by_reason"],
              r["balance_ok"]] for r in rows if r["source"] in ("products", "promotions", "corrections")]
    ids = [[k, v["missing"], v["written_twice"], v["no_raw_ancestor"]] for k, v in checks["ids"].items()]
    runs_t = [[r["run_id"], str(r["checked_at"])[:19], r["kind"], r["n"], r["unbalanced"]] for r in all_runs]
    b, a = checks["before"], checks["after"]
    return f"""<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><title>Row reconciliation, {ds}</title>
<style>{CSS}</style></head><body><main>
<h1>Row reconciliation: every raw row accounted for ({ds})</h1>
<p class="sub">Full rebuild run <code>{html.escape(run_id)}</code>, table <code>{ns}.reconciliation</code>. Raw rows come from an independent
re-read of the exports; curated rows from the curated tables; rejected rows from <code>{ns}.rejects</code>, by reason.
A unit balances when raw = curated + rejected.</p>
<div class="tiles">{tiles}</div>
<h2>From raw to kept</h2>{table(["Stage", "Rows", "Delta", "Reason"], [list(s) for s in stages(rows)])}
<h2>Every raw row id lands exactly once</h2>
<p>Each raw row id (file and row position) must appear once in the curated table or in rejects, and every curated or rejected row must have a raw ancestor.</p>
{table(["Source", "Missing", "Written twice", "No raw ancestor"], ids)}
<h2>Finance corrections: before and after (time travel to tag <code>before_corrections</code>)</h2>
{table(["", "Lines", "Discount GHS", "Net revenue GHS (all statuses)"], [["before", b["lines"], b["discount_ghs"], b["net_ghs"]], ["after", a["lines"], a["discount_ghs"], a["net_ghs"]]])}
<h2>Events, per source and month</h2>{table(["Source", "Month", "Raw", "Curated", "Rejected", "By reason", "Balances"], ev)}
<h2>Order lines, per export file</h2>{table(["Export", "Raw", "Curated", "Rejected", "By reason", "Balances"], ol)}
<h2>Reference data and corrections, in total</h2>{table(["Source", "Raw", "Curated", "Rejected", "By reason", "Balances"], other)}
<h2>Every run recorded</h2><p>The table is an audit log: each build and each single-month reprocess adds its own rows.</p>
{table(["Run", "Checked at (UTC)", "Kind", "Balance rows", "Unbalanced"], runs_t)}
</main></body></html>"""


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--dataset", required=True, choices=sorted(config.NAMESPACES))
    ap.add_argument("--log", required=True, type=Path, help="build log of the full rebuild (its run id is read from it)")
    args = ap.parse_args()
    found = re.search(r"run (\d{8}T\d{6}Z-[0-9a-f]{8}) dataset=", args.log.read_text(encoding="utf-8"))
    if not found:
        raise SystemExit(f"{args.log}: no run id found")
    run_id = found.group(1)
    ns = config.namespace(args.dataset)
    spark = config.spark_session(f"reconcile_report_{args.dataset}")
    try:
        rows, all_runs = balance(spark, ns, run_id), runs(spark, ns)
    finally:
        spark.stop()
    if not rows:
        raise SystemExit(f"no reconciliation rows for run {run_id}")
    out = config.REPORT_DIR / f"reconcile_report_{args.dataset}.html"
    out.write_text(page(args.dataset, ns, run_id, rows, log_checks(args.log, run_id), all_runs), encoding="utf-8")
    log.info("wrote %s: %d units, unbalanced %d, runs %d", out, len(rows),
             sum(not r["balance_ok"] for r in rows), len(all_runs))
    return 0


if __name__ == "__main__":
    sys.exit(main())
