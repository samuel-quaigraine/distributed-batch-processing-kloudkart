# Post-mortem: a full rebuild killed in the middle of writing the events table (drill 1)

- **Date:** 2026-12-18. Blameless; written the same day.
- **Incident:** INC-003 in `knowledge/incidents.yaml`. A drill, run on the dev copy (`lake.kk_dev`), 4 CPU / 6 GB.
- **What the drill asks** (the course's drills matrix, drill 1): show from the table's own history what state it was left in and whether an analyst could have seen a half-written result; recover to the correct result using the runbook; clean up what the failed run left behind.

## Summary

A full dev rebuild was killed with SIGKILL while it was writing the events table, about 20 seconds into the write. The kill was sent to the Spark process, as an out-of-memory kill or a power cut would be.
- **The events table was never half-written** `[high]`. The killed write committed no snapshot. The table stayed on the previous complete version until the recovery run replaced it.
- **Two small tables had already been rewritten by the killed run** (products, promotions), with content identical to the version before, except the run id column. So for about 2.5 minutes they carried a different run id from the tables around them. No number changed.
- **The killed write left 312 data files (16.4 MB) that no snapshot names.** No query reads them. Iceberg's 24-hour guard keeps them until a maintenance run on or after 2026-12-19 02:24 UTC.
- **Recovery:** one rerun of the full rebuild, following runbook section 3, with `--deep-reconcile`. Every row reconciled, every raw file was checked row by row, and the golden check passed on all 10 tables.

## Timeline (UTC, 2026-12-18)

| Time | Event | Evidence |
|---|---|---|
| 02:21:47 | `drill_kill_midwrite.sh dev events 2` starts `build_history.py --dataset dev` | `evidence/drill1_dev_kill.txt` |
| 02:22:28 | killed run commits `products` snapshot 1777721645726136097 | `evidence/drill1_dev_state_after.txt` |
| 02:22:31 | killed run commits `promotions` snapshot 7704711186376761344 | same |
| 02:22:33 | events step starts | `evidence/drill1_dev_killed_run.log` |
| 02:22:39–02:23:43 | read, repeat-id count, shuffle by day (stages 30, 32, 34, all finished) | `evidence/drill1_dev_killed_run_stages.txt` |
| about 02:23:43 | the group-and-write stage starts writing day files | stage 34 ends at 02:23:43 (02:23:19 + 23.8 s) |
| 02:24:02 | the script sees the run's first new events data file | `evidence/drill1_dev_kill.txt` |
| about 02:24:04 | SIGKILL to the Spark JVM (2 s later); 312 data files written by then | same |
| 02:24:07 | job exit 137; 0 Spark or build processes left | same |
| 02:24:45 | recovery run 20261218T022445Z-c8f43fc6 starts, `--deep-reconcile` | `evidence/drill1_dev_recovery_run.log` |
| 02:25:00 / 02:25:03 | recovery commits products and promotions | `evidence/drill1_dev_state_after.txt` |
| 02:26:38 | recovery commits events snapshot 736282177018275774 (728 files, 2,156,785 rows) | same |
| 02:29:58 | every balance OK; row ids 0 missing, 0 written twice, 0 without a raw ancestor, 0 files unbalanced | `evidence/drill1_dev_recovery_run.log` |
| 02:30:12 | promotion lift written; recovery run ends | same |

## What state the tables were left in (from their own history)

From the snapshot history of every table, before and after (`evidence/drill1_dev_state_before.txt`, `evidence/drill1_dev_state_after.txt`; tool `work/jobs/tools/table_history.py`):

| Table | Last snapshot before the drill | Snapshot by the killed run | State between the kill and the recovery |
|---|---|---|---|
| products | 4103292728232216318 (2026-12-17 13:47) | **1777721645726136097** (02:22:28) | the killed run's version: same 1,200 rows in every column except `loaded_run_id` |
| promotions | 2547546863453721915 (2026-12-17 13:47) | **7704711186376761344** (02:22:31) | the killed run's version: same 74 rows except `loaded_run_id` |
| events | 3244230842042281737 (2026-12-17 13:52) | **none** | the previous complete version |
| rejects, order_lines, corrections_applied, reconciliation, promo_windows, promo_performance | their 2026-12-17 snapshots | **none** | the previous complete versions |

- **Equality of the two reference tables:** a two-way `EXCEPT ALL` over every column except `loaded_run_id` gives 0 rows each way; each killed-run snapshot holds one run id (`evidence/drill1_dev_reference_snapshots_equal.txt`).
- **The 312 unreferenced files** all carry the same write id (`62673094-d01f-453d-9356-0bc7ecb5bca7`), one per day folder, 312 of the 728 days. No snapshot of `events` references them. Maintenance's own count agrees: `unreferenced_files=312`, `orphans=0` deletable under the 24-hour rule (`evidence/drill1_dev_orphans_dry_run.txt`).
- **What was in flight:** the group-and-write stage of the events step. Its three earlier stages had finished; the write stage never finished, so it has no completion record in the event log, which stays marked `.inprogress` (`evidence/drill1_dev_killed_run_stages.txt`).

## Could an analyst have seen a half-written result?

**No** `[high]`.
- **Inside a table:** an Iceberg commit is atomic. The killed write never reached its commit, so a reader of `events` saw snapshot 3244230842042281737, the previous complete version, the whole time. The 312 files existed on disk but were not part of any version.
- **Across tables:** the steps commit one table after another, so a kill can leave tables out of step. Here it did, for products and promotions only, from 02:22:28 until 02:25:00. Their content was identical to the previous version, so every query result was the same; only the `loaded_run_id` lineage column pointed at a run that never finished.
- **Nana's numbers:** `promo_performance` is written last, only after the reconciliation passes. The killed run never got there, so the promotion table stayed on the previous complete run's result until the recovery replaced it with an equal one (golden check PASS).

## Root cause and contributing factors

- **Trigger (deliberate):** SIGKILL to the Spark JVM 2 seconds after the run's first events data file appeared (`work/jobs/drill_kill_midwrite.sh`).
- **Why the events table was safe:** Iceberg writes data files first and commits the snapshot once, at the end. The commit is the only step that changes what readers see.
- **Why two tables changed anyway:** a rebuild is a chain of separate commits, one per table, with no transaction across tables (runbook, section 0). The reference step had committed before the events step started.
- **Why the cleanup waits a day:** Iceberg's `remove_orphan_files` refuses files younger than 24 hours, because a write still in progress also has files no snapshot names. The project keeps that guard (`work/jobs/maintain_tables.py`, decision 7.1).

## What the runbook got right, and what it got wrong

**Right:**
- Section 1: "no `FAIL` and no final `END` means the process was killed". The killed run's log ends at `START events`, with exit 137.
- Section 1: the run finished only if `reconciliation` has rows for its run id. The killed run has none.
- Section 2: "inside one table: no" half-written result, and orphans are harmless.
- Section 3: the rerun for a failure in step 3 is the full rebuild; it repaired every table in one run.
- Section 7: orphans younger than 24 hours are kept; the dry run lists none deletable.

**Wrong or missing (fixed in `runbooks/recovery.md`, changelog 2026-12-18):**
1. Section 2's table had no row for a run stopped **after the reference step**, which leaves products and promotions from the killed run beside older events.
2. Section 1 had no single command to see each table's snapshots and its unreferenced files. Added: `tools/table_history.py`.
3. Section 7 did not say how long `--deep-reconcile` takes. Measured on dev: the reconcile step took 115.5 s, against 31.1 s without it (STEP 4 dev rebuild, `evidence/step4_rebuild_dev.log`). On the history it was measured afterwards (2026-12-18): 468.3 s against 121–129 s (`evidence/phase7_deep_reconcile_history.log`).
4. Nothing said that a killed run's event log stays marked `.inprogress`, so the history server lists it as incomplete. That is expected, not a second fault.

## Recovery steps taken

1. Read the state read-only from every table's history (above).
2. Reran the full dev rebuild with `--deep-reconcile` (run 20261218T022445Z-c8f43fc6, exit 0, about 5.5 min from 02:24:43 to 02:30:12 by its log). New snapshots: products 6758306022306039632, promotions 8076188381446730968, events 736282177018275774, order_lines 591598077915224485 (tag `before_corrections` 811302762312318447), promo_performance 2792915119170900247.
3. Reconciled: every balance OK; events, order lines and corrections 0 missing, 0 written twice, 0 without a raw ancestor; 0 unbalanced files, every file also checked row by row.
4. Golden check: PASS on 10 of 10 tables (`evidence/drill1_dev_golden_after_recovery.txt`), so the recovered tables equal the reference built before the redesign.
5. Cleanup: the 312 unreferenced files are listed; deleting them waits for the 24-hour guard.

## Follow-up actions

| Action | Owner | Status |
|---|---|---|
| Run `maintain_tables.py --dataset dev` on or after 2026-12-19 02:24 UTC, with no other job writing; expect `orphans=312` removed and the data check unchanged | student | done 2026-12-19: 312 removed (16,411,023 bytes), data unchanged on 10 of 10 tables (`evidence/inc003_orphan_removal_dev.txt`) |
| Runbook: row for "stopped after reference", the state command, `--deep-reconcile` time on dev, `.inprogress` event logs | data engineer | done (runbook changelog 2026-12-18) |
| Measure `--deep-reconcile` on the history once, so the runbook can give its cost there | data engineer | done 2026-12-18: reconcile 468.3 s against 121–129 s, rebuild about 24.5 min, every count 0 (`evidence/phase7_deep_reconcile_history.log`) |
| Write products and promotions after events, so a kill in the events step leaves no table changed | data engineer | done in code 2026-12-18 (PHASES 7.p7): `work/tests/check_build_order.py` FAILED before the change and PASSES after (`evidence/phase7_followups_tests_before.txt`, `evidence/phase7_followups_tests_after.txt`); confirmed on dev 2026-12-18: all 12 full rebuilds of the shuffle and AQE series ran events before reference (`evidence/phase7_conf_*_full_*_p*.log`, START lines) and reconciled with no mismatch |
