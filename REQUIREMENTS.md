# Requirements ledger

**Headline decision this work supports:** Nana Adjei's promotion budget for next quarter: do flash sales and Black Friday earn more than their discounts cost, measured as lift against comparable ordinary days. The second decision: whether to pay for a cluster, a bigger laptop, or neither.

**Primary audience:** Nana Adjei, business owner, non-technical (memo). Secondary: Adwoa, analyst, writes SQL (curated tables). Third: the Module 5B pipeline (reads the tables).

Rubric criteria are the seven in `context/grading_rubric.md`: C1 Analyze, C2 Pipeline quality, C3 Table format operations, C4 File layout, C5 Reasoning, C6 What reaches the client, C7 Operate.

Tick a row only when the evidence column points to a file:line that a grader can see in SUBMISSION_BUNDLE.md.

| ID | Brief wording (quoted) | Type | Rubric | Where answered (file:line) | Evidence (file) | Done |
|----|------------------------|------|--------|----------------------------|-----------------|------|
| R1 | "views, cart adds, purchases, orders and revenue net of discount inside its window, compared with the same window on comparable ordinary days, so the lift is visible" | question | C1, C6 | | | [ ] |
| R2 | "A straight answer on whether Kloud Kart needs distributed processing for this at today's volume and at triple it" | question | C5, C6 | | | [ ] |
| R3 | "and what the cheaper alternative would have been" | question | C5 | | | [ ] |
| R4 | "Someone has already suggested renting a cluster. Someone else says a bigger laptop would do. Nana wants to know which, if either, is true." | question | C5, C6 | | | [ ] |
| R5 | "A curated, queryable history of every shopper event and order line ... that Adwoa can query with SQL" | deliverable | C2, C3 | | | [ ] |
| R6 | "Finance's correction list applied, with the ability to show the numbers before and after the correction" | deliverable | C3 | | | [ ] |
| R7 | "A full rebuild of the curated history in under 20 minutes on the lab machine ... measured, not estimated" | constraint | C2 | | | [ ] |
| R8 | "one month reprocessed in under 3 minutes without touching the others" | constraint | C2 | | | [ ] |
| R9 | "most of her questions now look at the last 90 days, by day and by category" (without rebuilding) | deliverable | C3, C4 | | | [ ] |
| R10 | "Finance will want every corrected line to say why it was corrected" (without rebuilding) | deliverable | C3 | | | [ ] |
| R11 | "4 CPUs and 6 GB for Spark, 2 GB and 2 CPUs for the Pandas baseline. Numbers taken with the limits raised don't count." | constraint | all | | | [ ] |
| R12 | "No Python UDFs, including pandas UDFs, over the events or order lines" | constraint | C2 | | | [ ] |
| R13 | "Every source is read with an explicit schema; no schema inference and no schema merging" | constraint | C2 | | | [ ] |
| R14 | "The raw exports are evidence. Never modify, move or delete anything the generator wrote" | constraint | C2 | | | [ ] |
| R15 | "The curated history is stored as Apache Iceberg tables" | constraint | C3 | | | [ ] |
| R16 | "every raw row is accounted for, from the exports to the curated tables, with the reason for every row that doesn't make it through" | constraint | C1, C2 | | | [ ] |
| R17 | "Spark UI or history-server evidence (stages, shuffle, spill, task skew) for any claim about why something is slow or fast" | constraint | C1, C2 | | | [ ] |
| R18 | "No secret is written down anywhere except your own .env, which is never committed" | constraint | all | | | [ ] |
| R19 | data_findings.md: "every problem found, how you detected it, and its effect on Nana's promotion numbers if uncaught, ranked by danger ... list what looked wrong but isn't" | deliverable | C1 | data_findings.md:33 (F-01..F-09 ranked), :15 (reconciliation), :123 (decoys), :138 (could not verify) | work/reports/profile_history.json; work/reports/order_ts_shift_history.json; evidence/phase1_*; reports/profile_report.html | [x] |
| R20 | "PySpark batch jobs that rebuild the curated Iceberg tables end to end ... a command that reprocesses a single month ... the promotion-performance table ... a table-maintenance job" | deliverable | C2, C3 | | | [ ] |
| R21 | ADRs (4–6): "distributed processing ... tested against at least one single-machine alternative you actually ran; the layout ...; how duplicates and corrections are applied; ... uneven work across tasks" | deliverable | C5, C4 | | | [ ] |
| R22 | runtime_report.md: "where and why the Pandas baseline fails, with peak memory and the largest scale it survives; the same job in Spark with UI evidence; tuning steps ... before/after; file-layout experiments ...; whether the 20 minutes and 3 minutes targets held" | deliverable | C1, C2, C4 | | | [ ] |
| R23 | Memo: "one-page ... business language, no tool names: what the promotions actually did, whether she needs to pay for a cluster, what the corrections changed, and what you couldn't verify" | deliverable | C6 | | | [ ] |
| R24 | "One improvement beyond the brief, built and justified by what it's worth to Nana, Adwoa or the Module 5B pipeline" | deliverable | C6 | | | [ ] |
| R25 | "write runbooks/recovery.md: how to tell whether a run finished, ... recover ..., re-run one month safely, ... roll a table back" | deliverable | C7 | | | [ ] |
| R26 | Drill 1: "Show, from the table's own history, what state it was left in and whether Adwoa could have seen a half-written result; recover ...; clean up" | deliverable | C7 | | | [ ] |
| R27 | Drill 2: "either handle the change correctly or stop loudly with a clear message" | deliverable | C7 | | | [ ] |
| R28 | Post-mortems: "within a day: timeline, impact on Nana's numbers, how it was detected, what the runbook got right and wrong, contributing factors, and the follow-up actions you took. Update the runbook" | deliverable | C7 | | | [ ] |
| R29 | Implied: Module 5B "will read what you build"; Nana "doesn't want a curated history that has to be rebuilt the first time something changes" | implied | C3, C4 | | | [ ] |
| R30 | Implied: "not everything that looks wrong actually is" → decoys documented, not "fixed" | implied | C1 | data_findings.md:123-136 (10 decoys, each with why it is fine) | work/reports/profile_history.json; evidence/phase1_findings_details_history.txt | [x] |
| R31 | Implied: the history "spans both" platforms (mid-2025 move) → check each source for pre/post differences | implied | C1 | data_findings.md:69 (F-04), :114 (F-09), :127 (time-zone decoy), :134 (ID lengths) | work/reports/inventory_history.json; work/reports/profile_history.json (click_old vs click_new); work/jobs/schemas.py | [x] |

## Rubric plan
| Criterion | What full marks looks like here | File(s) that will prove it |
|-----------|----------------------------------|-----------------------------|
| C1 Analyze | Every real problem ranked by effect on lift, counts that reconcile, decoys listed; Pandas OOM with peak memory and survivable scale vs Spark with UI evidence | `data_findings.md`, `evidence/measurements.csv`, `runtime_report.md`, `evidence/spark_ui/` |
| C2 Pipeline quality | End-to-end rebuild from exports + `.env`; explicit schemas; built-ins only; month-reprocess = full-rebuild test; tuning before/after; targets met or honestly missed | `work/jobs/`, `work/tests/`, `runtime_report.md` |
| C3 Table format ops | Iceberg; partition and schema evolution without rewrite (metadata-table proof); awkward corrections handled; time-travel before/after; maintenance effect shown | DDL + metadata query output in `evidence/`, `data_findings.md` corrections section |
| C4 File layout | File count, bytes scanned, runtime measured per layout on Adwoa's and 5B's real queries | `runtime_report.md` layout table, layout ADR |
| C5 Reasoning | 4–6 ADRs (`h3lp/` template) with real alternatives, cost if wrong, including analytical choices (comparable-day baseline) | `decisions/` |
| C6 Client | One-page memo, no tool names, caveats up front; built improvement with worked example | `client_memo.md`, `improvement.md` |
| C7 Operate | Runbook followed in both drills; no visible half-result; changed column caught; post-mortems with actions done | `runbooks/recovery.md`, `postmortems/` |
