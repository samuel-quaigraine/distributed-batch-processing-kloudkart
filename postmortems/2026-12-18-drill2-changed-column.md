# Post-mortem: a new order export with a renamed column (drill 2)

- **Date:** 2026-12-18. Blameless; written the same day.
- **Incident:** INC-004 in `knowledge/incidents.yaml`. A drill, run on the dev copy (`lake.kk_dev`), 4 CPU / 6 GB.
- **What the drill asks** (the course's drills matrix, drill 2): a column changes in a new export dropped beside the history. The pipeline must handle it correctly or stop loudly with a clear message. Silently producing wrong numbers is the failure being tested.

## Summary

A new order export was dropped beside the dev exports. In it, the discount column `discount_ghs` had been renamed `discount_amount_ghs`.
- **The run stopped loudly, before writing anything** `[high]`. The schema gate failed 2.7 s after the run started, before a Spark session existed. The message named the file, the missing column and the unexpected one. The exit code was 1.
- **No table changed** `[high]`. All 9 dev tables have the same current snapshot before and after the drill, and the same unreferenced-file counts.
- **What the gate prevented** `[high]` for the read, `[med]` for the effect. Read without the gate, with the production schema, all 5,233 discounts in the file come back empty. That hides GHS 39,191.45 of discount, all of it on 305 promotion lines. The file is a newer copy of September 2026's orders, so under the newest-copy rule (ADR-003) it would replace those lines. Their discount would sum to 0 and their net revenue would drop out of the totals, while their orders still counted. Spark raises no error for a missing column: this is exactly the silent failure the drill tests.
- **Two problems were found:**
  - the runbook pointed at a gate report that a failed gate never writes;
  - the drill's own tool added a second, unplanned difference to the file.

## Timeline (UTC, 2026-12-18)

| Time | Event | Evidence |
|---|---|---|
| 02:48:06 | `drill2_make_export.py` starts | `evidence/drill2_dev_make_export.log` |
| 02:48:12 | `/home/jovyan/data/drill2` holds 9,226 links to dev exports plus 1 new file, `orders/export_date=2026-10-09/part-00000.parquet` (5,233 rows, `exported_at` 7 days after its source) | same |
| 02:48:18.642 | `build_history.py --dataset drill2` starts, run 20261218T024818Z-b202f567, namespace `lake.kk_dev` | `evidence/drill2_dev_run.log` |
| 02:48:18.643 | `START schema gate` | same |
| 02:48:21.343 | `FAIL schema gate after 2.7s`: `SchemaGateError: 1 raw file(s) failed the schema gate; nothing was written`; exit 1 | same; also `work/logs/build_history.log` |
| about 02:49–02:50 | every dev table's state read again, read-only | `evidence/drill2_dev_state_after.txt` |
| 02:50:29 | the counterfactual read (no gate, production schema), read-only | `evidence/drill2_dev_silent_read.txt` |

## Impact on Nana's numbers

**None** `[high]`. No table was written, so the promotion table still holds the last good run's result (snapshot 3943344192237226879, before and after).

| Table | Current snapshot before (`evidence/drill2_dev_state_before.txt`) | After (`evidence/drill2_dev_state_after.txt`) |
|---|---|---|
| products | 1169565694823099323 | same |
| promotions | 5518394140299777433 | same |
| events | 4751123256278304865 | same |
| rejects | 990962658959066366 | same |
| order_lines | 3032412929016374951 | same |
| corrections_applied | 3645395811025739251 | same |
| reconciliation | 5548042245118836243 | same |
| promo_windows | 7239865939239262925 | same |
| promo_performance | 3943344192237226879 | same |

- Unreferenced data files: unchanged. Events still has the 312 files from drill 1 (16,411,023 bytes); every other table has 0.
- **The cost of stopping:** while the export is unresolved, no new data loads at all, not even the files that are fine. On a real day, Adwoa's tables would stay at the last good run until the column's meaning is agreed (runbook section 5).

## Detection

- **How:** the schema gate (`work/jobs/schema_gate.py`) compares each Parquet file's footer, as exact `name:type` pairs, with its contract. Orders exports from 2025-08-02 on use `ORDERS_V2`. The gate runs before the Spark session starts.
- **How fast:** 2.7 s from the start of the run. Nothing was read into Spark and nothing was written.
- **The message, as logged:**
  `orders/export_date=2026-10-09/part-00000.parquet: does not match ORDERS_V2; missing ['discount_ghs:decimal128(12, 2)'], unexpected ['discount_amount_ghs:decimal128(12, 2)', 'export_date:dictionary<values=string, indices=int32, ordered=0>']`
  It names the file, the contract, the expected column with its type, and what was found instead.

## Root cause and contributing factors

- **Trigger (deliberate):** a re-export of the 2026-10-02 dev order export with `discount_ghs` renamed `discount_amount_ghs` (same values, same type) and `exported_at` 7 days later (`work/jobs/drill2_make_export.py`). The 9,226 dev exports were linked, never copied or changed. The dev folder stays read-only.
- **Why it would have been silent without the gate:** a production read names its columns (`schemas.ORDERS_V2`, explicit, by name). Spark fills a column the file lacks with NULL and raises no error. The order-lines step rejects a line only when an id or a timestamp is NULL, not the discount. So the lines would have loaded.
- **Contributing factor in the drill tooling (found by the gate):** the file differed from its source in two ways, not one. `pyarrow.parquet.read_table` on one file inside an `export_date=…` folder reads the folder name as a partition column. The tool then wrote that column into the new file. The gate reported it as `unexpected 'export_date:dictionary<…>'`. The rename alone fails the gate (`missing discount_ghs`), so the drill's verdict holds. The counterfactual is not affected either: the explicit schema has no `export_date`, so the extra column is ignored. Fixed in the tool (`partitioning=None`, checked in the container: footer columns only). The same pitfall had been caught once before, in Phase 4, by the 3× copy tool's own test (`evidence/phase4_replicate_tests_run1_partition_column.txt`); the lesson stayed in that tool and was not carried to the new one, which had no test of its own. Any new tool that rewrites an export should check that the new file's footer equals the source's apart from the intended change. The drill2 folder was not rebuilt, because nothing is deleted until all phases are done.
- **Why the run stops instead of quarantining the file:** raw exports are evidence and are never moved (the lab's hard rules, rule 4). The gate checks every file before anything is written, so the only safe action is to stop the whole run.

## What the runbook got right, and what it got wrong

**Right:**
- Section 5: "A stop here means nothing was written; the tables are still the last good run's." True: 9 of 9 snapshots unchanged.
- Section 5, steps 2–5: leave the file alone, agree the meaning with the data owner, change the contract only with an ADR, and tell Adwoa which dates are not loaded.

**Wrong or missing (fixed in `runbooks/recovery.md`, changelog 2026-12-18):**
1. Step 1 said to read `work/reports/schema_gate_<dataset>.json`. A failed gate writes no report: `write_gate_report` runs only after `run_gate` returns (`work/jobs/build_history.py`, `gate()`), and no gate report file exists for the drill2 dataset. The file and column are named in the error, in the run's console output and in `work/logs/build_history.log`. The report file is only written on a pass.
2. Nothing said how to check a fix before rerunning, or how to see what a silent read would have done. Added: `tools/drill2_silent_read.py` as the pattern (read the file with the production schema and count the NULLs).

## Recovery steps taken

1. Read the error. One file, one contract, the renamed column named.
2. Checked every dev table's state, read-only: all 9 current snapshots and unreferenced-file counts equal the "before" state.
3. Ran the counterfactual read-only: 5,233 of 5,233 discounts NULL, GHS 39,191.45 hidden, on 305 promotion lines.
4. No rerun and no rollback: nothing was written, and the dev history (`--dataset dev`) does not hold the new file. A real recovery would wait for the data owner. If the rename means the same thing, add a documented rename for exports from that date in an ADR, rerun the affected month (runbook section 4), and reconcile.

## Follow-up actions

| Action | Owner | Status |
|---|---|---|
| Runbook section 5: where the gate's message is when it fails; how to measure what a silent read would do | data engineer | done (runbook changelog 2026-12-18) |
| `drill2_make_export.py`: read the source with `partitioning=None` so the drill file has only the planned change | data engineer | done (checked in the container; not re-run, the folder stays until all phases are done) |
| Write the gate report on failure as well, so section 5's step 1 has a file to read | data engineer | done 2026-12-18 (PHASES 7.p7): a failed gate writes `schema_gate_<dataset>_failed.json` with every problem; `work/tests/check_gate_report_on_failure.py` FAILED before and PASSES after (`evidence/phase7_followups_tests_before.txt`, `evidence/phase7_followups_tests_after.txt`); not yet re-run as a drill |
| Consider quarantining the failed file and loading the rest (a `SCHEMA_MISMATCH` reject reason) instead of stopping the run | data engineer | not done: rejected for now, since one late file would then leave a month half-loaded without anyone deciding it |
| Remove `/home/jovyan/data/drill2` (our own folder of links and one file; no raw export is touched) | student | after all phases are done |
