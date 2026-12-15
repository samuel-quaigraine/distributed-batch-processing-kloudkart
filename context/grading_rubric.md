# Grading rubric, and the evidence each criterion needs

Seven criteria, ~14.3% each. Every phase in `PHASES.md` names the criteria it serves. Before calling a phase done, check its evidence against this table.

| # | Criterion | What "good" looks like (rubric) | Evidence we must be able to point at |
|---|---|---|---|
| 1 | **Analyze**: data diagnosis and the single-machine failure | Every real problem found, quantified with reconciling counts, ranked by effect on the promotion numbers; decoys recognised as fine. Pandas failure explained with measured peak memory and the scale it survives, set against the Spark run with UI evidence (stages, shuffle, spill, skew). | `data_findings.md` (ranked findings, reconciliation table, "Looked wrong, is not wrong"); `evidence/measurements.csv`; `runtime_report.md` Pandas section; Spark UI exports in `evidence/spark_ui/` |
| 2 | **Apply / Create**: batch pipeline quality | Rebuilds end to end from the exports and `.env`; explicit schemas everywhere; built-ins only on the hot path; **single-month reprocess gives the same result as a full rebuild**; partition/shuffle/AQE tuning as measured before/after steps; both targets met or honestly missed. | `work/jobs/`; a test or query proving month-reprocess = full-rebuild (row counts plus checksums per month); `runtime_report.md` before/after table and results table |
| 3 | **Apply**: open table format operations | Curated output in Iceberg; mid-lab schema and partition changes on existing tables **without rewriting history**; corrections merged safely **including the awkward rows**; before/after by **time travel**; compaction, snapshot expiry and orphan clean-up **run with their effect shown**. | DDL and metadata-table queries (files unchanged after the change); corrections section in `data_findings.md` (awkward rows listed); `VERSION AS OF` before/after query output; maintenance run output (file counts, snapshots, bytes before and after) |
| 4 | **Evaluate**: file layout | Small files, compression and partitioning compared with real measurements of **file counts, bytes scanned and runtime**; layout matches how **Adwoa and Module 5B** will query; trade-offs stated. | `runtime_report.md` layout experiments table; layout ADR tying the choice to the 90-day/day/category queries and to 5B's reads |
| 5 | **Evaluate**: reasoning | ADRs name **every** judgement call, decide and defend it with the cost if wrong; distributed vs. single-machine tested with an alternative **actually run**, at today's volume **and at triple**; rejected alternatives are real. | 4–6 ADRs in `decisions/` (`h3lp/` template), each with real alternatives and a "cost if wrong"; the "is distributed justified" ADR with the numbers table and flip point |
| 6 | **Evaluate / Create**: what reaches the client | A memo Nana could act on **without a follow-up meeting**: what the promotions did, the cluster question answered plainly, what the corrections changed, what is unverified; plus one improvement reasoned in her or Adwoa's terms. | `client_memo.md` (one page, no tool names, no jargon); `improvement.md` plus the built thing |
| 7 | **Operate**: drills, runbook, post-mortems | Runbook worked under pressure or was fixed where it didn't; killed job left **no visible half-result** and was recovered to correct numbers; changed column **caught, not absorbed**; post-mortems blameless, specific, ending in actions **that were taken**. | `runbooks/recovery.md` (with a changelog); `postmortems/` (two); table history output; reconciliation after recovery; the schema gate's error message |

## Easy-to-miss points

- "Decoys recognised as fine": the "Looked wrong, is not wrong" table is graded, not optional.
- "Including the awkward rows": corrections that hit no line, hit a line twice, conflict, or arrive for duplicated lines each need a stated rule.
- "Effect shown" for maintenance: before/after numbers, not just "ran successfully".
- "Same result as a full rebuild": prove it, don't assume it.
- "Actions that were taken": post-mortem follow-ups must be done, not only listed.
