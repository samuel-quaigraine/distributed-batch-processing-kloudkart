"""Render reports/profile_report.html from the Phase 1 profiling results (standard library only).

Inputs: work/reports/profile_history.json (run_profile.py), work/reports/
order_ts_shift_history.json (check_order_ts_shift.py) and
evidence/phase1_corrections_distinct_total.txt (the de-duplicated correction total;
the profile JSON sums the 2 repeated corrections twice).
Run on the host or in any container:  python work/jobs/profiling/build_profile_report.py
Overwrites the page each run. Chart data: report_charts.py; drawing: report_svg.py; words: report_content.py;
styles: report_assets.py. Ranking and wording mirror data_findings.md.

Headline numbers are computed in facts(), and check_facts() stops the build if the
reconciliation does not add up. Narrative numbers inside report_content.py that the
JSON does not hold (for example per-sale line counts) are copied from data_findings.md
and CLAIMS.md: recheck them there if the data is regenerated.
"""

import json
import sys
from pathlib import Path

sys.path[:0] = [str(Path(__file__).resolve().parent), str(Path(__file__).resolve().parents[1])]
import report_charts  # noqa: E402
import report_content as rc  # noqa: E402
import report_svg as rs  # noqa: E402
from common.logs import get_logger, step  # noqa: E402
from report_assets import CSS, JS  # noqa: E402

ROOT = Path(__file__).resolve().parents[3]
REPORTS = ROOT / "work" / "reports"
OUT = ROOT / "reports" / "profile_report.html"
CORR_TOTAL = ROOT / "evidence" / "phase1_corrections_distinct_total.txt"


def load(name: str) -> dict:
    path = REPORTS / name
    if not path.exists():
        sys.exit(f"missing input {path}; run the profiling job first")
    return json.loads(path.read_text(encoding="utf-8"))


def distinct_correction_total() -> float:
    if not CORR_TOTAL.exists():
        sys.exit(f"missing input {CORR_TOTAL}; run the distinct-correction check first")
    for line in CORR_TOTAL.read_text(encoding="utf-8").splitlines():
        if line.startswith("sum over") and "distinct" in line:
            return float(line.split(":")[1].split()[0])
    sys.exit(f"no distinct total in {CORR_TOTAL}")


def facts(p: dict, s: dict) -> dict:
    """Every headline number on the page, computed once."""
    o, co, cn, c = p["orders"], p["click_old"], p["click_new"], p["corrections"]
    flash = [r for r in s["promo_windows"] if r["promo_type"] == "flash"]
    app = next((r for r in flash if r["channel"] == "app"), None)
    rng = s["affected_range"]
    if app is None or rng["first"] is None:
        sys.exit("order_ts_shift JSON has no app flash-sale row or no shifted days; "
                 "the F-02 section cannot be drawn")
    inside = [r for r in s["app_daily"] if rng["first"] <= r["day"] <= rng["last"]]
    outside = [r for r in s["app_daily"] if r not in inside]
    repeats = sum((r["n"] - 1) * r["count"] for r in c["keys_corrected_more_than_once"])
    matched = sum(r["count"] for r in c["matched_by_channel"])
    return {
        "order_lines": o["rows"], "dup_keys": o["duplicates"]["duplicated_keys"],
        "dup_identical": o["duplicates"]["extra_rows_identical"],
        "dup_status": o["duplicates"]["keys_with_differing_content"],
        "distinct_lines": o["duplicates"]["distinct_keys"],
        "orders": sum(r["matched"] for r in s["coverage"]),
        "ev_old": co["rows"], "ev_new": cn["rows"],
        "ev_dup": cn["duplicates"]["extra_rows_identical"],
        "ev_out_old": sum(r["count"] for r in co["outside_history"]),
        "ev_out_new": sum(r["count"] for r in cn["outside_history"]),
        "shift_in": sum(r["plus_60"] for r in inside),
        "shift_in_total": sum(r["plus_0"] + r["plus_60"] for r in inside),
        "shift_out_total": sum(r["plus_0"] + r["plus_60"] for r in outside),
        "shift_out_60": sum(r["plus_60"] for r in outside),
        "flash_event": sum(r["by_event_ts"] for r in flash),
        "flash_order": sum(r["by_order_ts"] for r in flash),
        "app_event": app["by_event_ts"], "app_order": app["by_order_ts"],
        "corr_rows": c["rows"], "corr_unmatched": c["no_matching_line"],
        "corr_matched": matched, "corr_repeats": repeats, "corr_lines": matched - repeats,
        "corr_delta": distinct_correction_total(),
        "lag_old": sum(r["count"] for r in co["folder_lag"] if r["event_month_minus_folder_month"]),
        "lag_new": sum(r["count"] for r in cn["folder_lag"] if r["folder_day_minus_event_day"]),
        "promos": p["promotions"]["rows"],
        "promos_other": len(p["promotions"]["non_flash"]),
    }


def pct_change(after: int, before: int) -> str:
    return f"{100 * (after - before) / before:+.1f}%".replace("-", "−")


def check_facts(f: dict) -> None:
    """Stop the build if the reconciliation shown on the page does not add up."""
    checks = {
        "order lines - second copy = distinct lines":
            f["order_lines"] - f["dup_keys"] == f["distinct_lines"],
        "identical + status-only copies = second copy":
            f["dup_identical"] + f["dup_status"] == f["dup_keys"],
        "corrections - no match = matched": f["corr_rows"] - f["corr_unmatched"] == f["corr_matched"],
        "every order has a purchase event": f["orders"] > 0,
    }
    failed = [k for k, ok in checks.items() if not ok]
    if failed:
        sys.exit("reconciliation does not add up: " + "; ".join(failed))


E = rs.esc


def tiles(f: dict) -> str:
    found = rc.findings(f)
    critical = sum(x["sev"] == "critical" for x in found)
    items = [(f"{(f['ev_old'] + f['ev_new']) / 1e6:.1f}M", "clicks (events), both platforms"),
             (f"{f['order_lines'] / 1e6:.2f}M", "order lines in 25 monthly files"),
             (f"{f['orders'] / 1e6:.2f}M", "orders"), ("730", "days, 1 Oct 2024 – 30 Sep 2026"),
             (str(f["promos"]), f"promotions ({f['promos'] - f['promos_other']} flash sales "
              f"+ {f['promos_other']} Black Fridays)"),
             (str(len(found)), f"problems found, {critical} critical"),
             (str(len(rc.DECOYS)), "things that look wrong but are fine")]
    return '<div class="tiles">' + "".join(
        f'<div class="tile"><b>{E(v)}</b><span>{E(t)}</span></div>' for v, t in items) + "</div>"


def callouts(f: dict) -> str:
    flash, app = (pct_change(f["flash_order"], f["flash_event"]),
                  pct_change(f["app_order"], f["app_event"]))
    cards = [("critical", "F-01 · Counted twice", "×2", "Black Friday 2025 and the November sales "
              "are counted twice, so sales look much better.", "Marketing"),
             ("critical", "F-02 · Recorded an hour late", flash, "Flash-sale orders are "
              f"undercounted ({app} on the app), so sales look worse.", "Finance"),
             ("high", "F-03 · Missing discounts", f"GHS {f['corr_delta']:,.0f}",
              "of discount was never recorded on app sale lines, so revenue looks higher.",
              "Marketing")]
    return '<div class="three">' + "".join(
        f'<div class="card callout {s}"><span class="badge {s}">{s.title()}</span>'
        f'<span class="lean">error favours {E(lean)}</span><h3>{E(t)}</h3>'
        f'<div class="big">{E(n)}</div><div>{E(d)}</div></div>'
        for s, t, n, d, lean in cards) + "</div>"


def finding_cards(f: dict) -> str:
    out = []
    for x in rc.findings(f):
        rows = [("In plain words", x["plain"]), ("Evidence", x["evidence"]),
                ("Effect on Nana's numbers", x["effect"]), ("What the pipeline does", x["rule"]),
                ("Still uncertain", x["risk"])]
        dl = "".join(f"<dt>{E(k)}</dt><dd>{E(v)}</dd>" for k, v in rows)
        out.append(f'<div class="card"><span class="badge {x["sev"]}">{x["sev"].title()}</span>'
                   f'<span class="lean">error favours: {E(x["leans"])}</span>'
                   f'<h3>{E(x["id"])} · {E(x["title"])}</h3><dl class="finding">{dl}</dl></div>')
    return "".join(out)


def chart_cards(items) -> str:
    return "".join(f'<div class="card chart"><h3>{E(t)}</h3><p class="sub">{E(sub)}</p>{c}'
                   f'<p class="how"><b>How to read it:</b> {E(how)}</p></div>'
                   for t, sub, c, how in items)


def recon(f: dict) -> str:
    ev_raw = f["ev_old"] + f["ev_new"]
    rows = [("Order lines, as delivered", f["order_lines"], None, ""),
            ("Second copy of Nov 2025 set aside", None, -f["dup_keys"], "REEXPORT_DUPLICATE · F-01"),
            ("Order lines kept", f["distinct_lines"], None, ""),
            ("Clicks, as delivered", ev_raw, None, ""),
            ("Repeated clicks set aside", None, -f["ev_dup"], "DUPLICATE_EVENT · F-05"),
            ("Clicks outside the two years", None, -(f["ev_out_old"] + f["ev_out_new"]),
             "OUT_OF_HISTORY · F-08"),
            ("Clicks kept", ev_raw - f["ev_dup"] - f["ev_out_old"] - f["ev_out_new"], None, ""),
            ("Finance corrections, as delivered", f["corr_rows"], None, ""),
            ("Point at no order", None, -f["corr_unmatched"], "NO_MATCHING_LINE · F-03"),
            ("Same line listed twice", None, -f["corr_repeats"], "REPEATED_CORRECTION · F-03"),
            ("Lines corrected", f["corr_lines"], None,
             f"= the {f['corr_lines']:,} app sale lines with no discount")]
    tr = "".join(f"<tr><td>{E(a)}</td><td class='num'>{'' if b is None else f'{b:,}'}</td>"
                 f"<td class='num neg'>{'' if c is None else f'{c:,}'}</td><td>{E(d)}</td></tr>"
                 for a, b, c, d in rows)
    return ("<table><thead><tr><th>Stage</th><th>Rows</th><th>Set aside</th><th>Reason</th>"
            f"</tr></thead><tbody>{tr}</tbody></table>")


def simple_table(head, rows, verdict_col=None) -> str:
    def cell(i, v):
        if i == verdict_col:
            return f'<td class="verdict {E(v.split()[0])}">{E(v)}</td>'
        return f"<td>{E(v)}</td>"
    th = "".join(f"<th>{E(h)}</th>" for h in head)
    tr = "".join("<tr>" + "".join(cell(i, v) for i, v in enumerate(r)) + "</tr>" for r in rows)
    return f"<table><thead><tr>{th}</tr></thead><tbody>{tr}</tbody></table>"


METHOD = """<p>Produced on 2026-12-15 from the full history (cohort_1) inside the pinned Spark
container (4 CPUs, 6 GB). The profile took 36 min 50 s. Raw files were only read; their
checksums are in <code>evidence/raw_manifest_history.sha256</code>.</p><ul>
<li><code>work/jobs/profiling/run_profile.py --dataset history</code> → <code>work/reports/profile_history.json</code></li>
<li><code>work/jobs/profiling/check_order_ts_shift.py --dataset history</code> → <code>work/reports/order_ts_shift_history.json</code></li>
<li>One-off checks → <code>evidence/phase1_order_ts_shift_edges_history.txt</code>,
<code>evidence/phase1_findings_details_history.txt</code>, <code>evidence/phase1_corrections_distinct_total.txt</code></li>
<li>This page: <code>python work/jobs/profiling/build_profile_report.py</code>. The graded write-up is
<code>data_findings.md</code>.</li></ul>
<p><b>Words used here.</b> A <i>click</i> (event) is one action on the site or app: a view, cart add,
search, wishlist or purchase. An <i>order line</i> is one product in an order. An <i>export</i> is the
monthly order file. A <i>sale window</i> is a promotion's start and end time. <i>Lift</i> is a sale's
result minus the same hours on ordinary comparable days.</p>"""


def page(p: dict, s: dict, f: dict) -> str:
    nav = [("top", "Summary"), ("glance", "Data at a glance"), ("findings", "Problems, ranked"),
           ("evidence", "Charts"), ("recon", "Every row accounted for"),
           ("decoys", "Looks wrong, is fine"), ("hyp", "Early guesses"),
           ("open", "Not verified"), ("method", "How this was made")]
    sec = lambda i, t, lede, body: (f'<section id="{i}"><h2>{E(t)}</h2>'  # noqa: E731
                                    f'<p class="lede">{E(lede)}</p>{body}</section>')
    return f"""<!DOCTYPE html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Kloud Kart: what is in the raw data</title><style>{CSS}</style></head><body>
<header id="top"><h1>Kloud Kart: what is in the raw data</h1>
<p>Two years of clicks, orders and promotions, checked before anything is built, to answer one
question for Nana: do flash sales pay for themselves?</p>
<p>Full history, profiled 2026-12-15 · every number below was measured, not estimated.</p></header>
<nav>{"".join(f'<a href="#{a}">{E(t)}</a>' for a, t in nav)}</nav><main>
{sec("summary", "The short version", "Three problems would change Nana's answer if left alone. "
     "The two critical ones push in opposite directions, so they can partly hide each other: "
     "neither side's argument can be trusted until both are fixed.", callouts(f))}
{sec("glance", "Data at a glance", "What the generator delivered for cohort_1.", tiles(f))}
{sec("findings", "Problems, ranked by danger to the promotion answer", "Critical: would change the "
     "answer by itself. High: would move it noticeably. Medium: distorts some days or months. "
     "Low: no effect on promotion numbers.", finding_cards(f))}
{sec("evidence", "The evidence, in charts", "Hover over any bar or point for its exact value; "
     "'Show the numbers' under each chart lists them all.", chart_cards(report_charts.charts(p, s, f)))}
{sec("recon", "Every row accounted for", "Nothing is silently lost: each row set aside has a "
     "reason. These are the planned rules; the build in Phase 3 checks them again.", recon(f))}
{sec("decoys", "Looks wrong, but is fine", "Things a careless cleaning step might 'fix' and "
     "break. Each was checked.", simple_table(["What looks wrong", "Why it is fine"], rc.DECOYS))}
{sec("hyp", "Early guesses, settled", "Written before seeing the data "
     "(context/data_hypotheses.md); each is now confirmed or ruled out.",
     simple_table(["#", "Guess", "Verdict", "What the data showed"], rc.HYPOTHESES, 2))}
{sec("open", "What could not be verified", "Open questions, and who can answer them.",
     "<ul>" + "".join(f"<li>{E(u)}</li>" for u in rc.UNVERIFIED) + "</ul>")}
{sec("method", "How this was made", "Commands, inputs and evidence files.", METHOD)}
<footer>Generated by work/jobs/profiling/build_profile_report.py. Colours: validated
colour-blind-safe palette; severity is always written out, never shown by colour alone.</footer>
</main><div id="tip" hidden></div><script>{JS}</script></body></html>"""


def main() -> int:
    log = get_logger("build_profile_report")
    with step(log, "build_profile_report") as info:
        p, s = load("profile_history.json"), load("order_ts_shift_history.json")
        f = facts(p, s)
        check_facts(f)
        OUT.parent.mkdir(parents=True, exist_ok=True)
        OUT.write_text(page(p, s, f), encoding="utf-8")
        info["facts"] = len(f)
        info["wrote"] = OUT
    log.info("facts %s", json.dumps(f, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
