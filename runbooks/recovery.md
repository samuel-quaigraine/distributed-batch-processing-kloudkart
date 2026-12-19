# Recovery runbook: Kloud Kart curated history

**Status:** in use, rehearsed by both drills (2026-12-18); first drafted 2026-12-16. Built from the Phase 3 code and from incident INC-001; updated for the Phase 5 change (section 8) and for the redesign of 2026-12-17 (per-file reconcile, `--deep-reconcile`, current timings). Rehearsed by drill 1 (a rebuild killed mid-write, dev, 2026-12-18, `postmortems/2026-12-18-drill1-killed-events-write.md`) and drill 2 (a renamed column in a new export, dev, 2026-12-18, `postmortems/2026-12-18-drill2-changed-column.md`). The changelog at the end records every fix.

**Who this is for:** whoever is on call when a `build_history.py` or `maintain_tables.py` run fails or is stopped. It assumes no knowledge of the code.

**The rule that keeps you safe:** never edit, move or delete anything under `/home/jovyan/data` (the raw exports). Those files are the evidence; every fix below either reruns from them or moves a table's pointer back.

## 0. Setup for every command

From the project folder, in Git Bash on the host:

```bash
export MSYS2_ARG_CONV_EXCL='*'; export MSYS_NO_PATHCONV=1
J=/home/jovyan/work/jobs
DS=history          # or dev
NS=kk               # kk for history, kk_dev for dev
sql() { docker compose exec -T spark spark-sql -S -e "$1" 2>/dev/null; }   # read-only queries in this runbook
```

`sql` uses the container's Spark settings, so the `lake` catalog is already there [high: checked 2026-12-16, three read-only queries in 20 s, `evidence/phase6_runbook_sparksql_check.txt`].

**The curated tables** (all in `lake.$NS`): `products`, `promotions`, `events`, `order_lines`, `corrections_applied`, `rejects`, `reconciliation`, `promo_windows`, `promo_performance`.

**Since the Phase 5 change (2026-12-16):** `events` writes new data partitioned by **day**; files written before stay by month until their month is rerun. Since the final rebuilds of 2026-12-17, every `events` file is by day: 730 files, one per day (`evidence/gate3_files_history.txt`). `order_lines` has a column `correction_reason`, set on the lines Finance corrected. Section 8 explains what this changes for recovery.

**What a full rebuild writes, in order** (each line is one or more separate commits; there is no transaction across tables):

| # | Step | Tables it commits |
|---|---|---|
| 1 | schema gate | none (it only reads; a mismatch stops the run before any write) |
| 2 | reference | `products`, `promotions` |
| 3 | events | if still by month, the partition change on `events` (metadata only); the write properties `write.distribution-mode=none` and `write.spark.fanout.enabled=true` (metadata only, ADR-004); then `events`, then `rejects` (delete its old rows, append the new ones) |
| 4 | order lines | if missing, the column `correction_reason` on `order_lines` (metadata only); then `order_lines`, then `rejects` |
| 5 | corrections | tag `before_corrections` on `order_lines`, then MERGE into `order_lines` (sets `discount_ghs` and `correction_reason`), then `corrections_applied`, then `rejects` |
| 6 | reconcile | `reconciliation` (a failed balance fails the run after it is recorded) |
| 7 | promotion lift | `promo_windows`, `promo_performance` (only after step 6 passed) |

A month run (`--month YYYY-MM`) does steps 1, 3, 4, 5 and 6 for that month only, then step 7 whole.

## 1. Did the run finish?

Check the first three. The table history is the source of truth; the log is only a hint. The fourth explains what a killed run leaves behind.

1. **Exit status.** 0 means finished. Anything else means it failed or was stopped.
2. **The log**, `work/logs/build_history.log` (host path; the job appends to it). A finished run has, for its run id:
   - an `END <step> ok` line for every step in the table above, ending with `END promo performance ok`;
   - a line `gate mismatches none; row ids {...}` with every count 0.
   A `FAIL <step> after N s` line names the step that failed. No `FAIL` and no final `END` means the process was killed.
   ```bash
   grep "<run_id>\|FAIL" work/logs/build_history.log | tail -20
   ```
3. **The tables' own history.** For each table the step should have written:
   ```bash
   sql "SELECT made_current_at, snapshot_id, is_current_ancestor FROM lake.$NS.order_lines.history ORDER BY made_current_at DESC LIMIT 5"
   sql "SELECT committed_at, snapshot_id, operation, summary['added-records'], summary['deleted-records'] FROM lake.$NS.order_lines.snapshots ORDER BY committed_at DESC LIMIT 5"
   sql "SELECT run_id, count(*), sum(CAST(NOT balance_ok AS INT)) AS unbalanced FROM lake.$NS.reconciliation GROUP BY run_id ORDER BY max(checked_at) DESC LIMIT 3"
   ```
   Where the tag points: `sql "SELECT name, type, snapshot_id FROM lake.$NS.order_lines.refs"`.
   The run finished only if `reconciliation` has rows for its run id with `unbalanced = 0` and `promo_performance` has a snapshot after them.

   **All tables at once** (read only): the last snapshots of every table, its tags, and the data files on disk that no snapshot names (what a killed write leaves):
   ```bash
   docker compose exec -T spark spark-submit $J/tools/table_history.py --dataset $DS --last 4 2>&1 | grep " table_history "
   ```
   A table with no snapshot from the failed run was not changed by it. Unreferenced files that appear after a failure are its unfinished write (drill 1: 312 files, all from one write id).
4. **The Spark event log** of a killed run stays marked `.inprogress` (`lake/spark-events/eventlog_v2_<app>/appstatus_<app>.inprogress`), so the history server shows it as incomplete. That is expected after a kill, not a second fault. Its finished stages still show how far the run got (`tools/eventlog_stages.py`).

## 2. Could anyone have seen a half-written result?

- **Inside one table: no.** An Iceberg commit is atomic. A reader sees the snapshot before the commit or the one after it, never part of a write. Files a killed write left on disk are not in any snapshot, so no query reads them (they are orphans, section 6).
- **Across tables: yes, for a while.** The steps commit one table after another. A run stopped between two commits leaves the tables out of step with each other. The known cases:

| Stopped after | What a reader sees until the rerun | How you can tell |
|---|---|---|
| `events` killed mid-write (drill 1), full build since 2026-12-18 | nothing new: events run first, so no table of the failed run is committed yet (only `source_files` if the exports added a file). Before the change, `products` and `promotions` were already committed by the killed run (drill 1), with the same content and a new `loaded_run_id` | no table has a snapshot newer than the previous run's, apart from `source_files` |
| step 2 `reference`, after `events` committed | new events with their rejects, `products` and `promotions` from the failed run | `products` snapshot newer than this run's `order_lines` |
| step 3 `events`, before its `rejects` | new events, old rejects for them | reconciliation of this run missing; the next reconcile fails loudly |
| step 4 `order_lines`, before step 5's MERGE | order lines **without** Finance's corrections, tagged `before_corrections` (INC-001) | the newest `order_lines` snapshot is an `overwrite` and the tag points at it; no `corrections_applied` rows of this run |
| step 5 MERGE, before `corrections_applied` | corrected lines, an out-of-date audit table | `corrections_applied.run_id` older than the MERGE |
| a month run, between `events` and `order_lines` of M | events of M new, order lines of M old (decision 6.9) | month's `order_lines` snapshot older than its `events` snapshot |
| anything before step 7 | the **previous** run's promotion lift, consistent with the previous tables | `promo_performance` snapshot older than this run's `reconciliation` rows |

Adwoa's promotion numbers come from `promo_performance`, which is written last and only after the reconciliation passed. So a stopped run never publishes lift from unbalanced tables; it leaves the previous lift in place.

## 3. Recover a failed or stopped run (the default: rerun)

Every step replaces what it owns, so a rerun repairs every case in section 2. Prefer it to a rollback.

1. Find the step that failed (section 1). Read `knowledge/incidents.yaml`: has this happened before?
2. If the failure was the **schema gate**, go to section 5 first. Rerunning will fail the same way.
3. Fix the cause if it is in the code or the environment (memory, disk, Docker stopped). Do not raise the pinned limits (4 CPU / 6 GB).
4. Rerun, choosing the smallest run that repairs it:

| What failed | Rerun |
|---|---|
| a month run (`--month M`) | the same month: `--month M` |
| a full rebuild, in step 2 or 3 | the full rebuild (no `--from-step`); add `--deep-reconcile` if the events write was killed (section 7) |
| a full rebuild, in step 4 or 5 (order lines or corrections) | `--from-step order_lines` (reuses products, promotions and events, re-checks them in the reconcile) |
| a full rebuild, in step 6 or 7 | `--from-step order_lines` |

```bash
docker compose exec -T spark spark-submit $J/build_history.py --dataset $DS --from-step order_lines; echo "exit $?"
```
   Steps 4 and 5 always run together in one run (decision 4.2): never correct an order-lines table that a later step 4 has overwritten.
5. Check section 1 again for the new run id, then reconcile (section 7).

**Timings to expect** (4 CPU / 6 GB, history; final redesign series of 2026-12-17, `runtime_report.md`, "Redesign of the events step"): **a full rebuild takes about 20 min (median 1,217 s; 1,145–1,240 s in the series, and up to 1,384 s in the gate before it), and one month about 4.6 min (median 278 s, worst 282 s).** `--from-step order_lines` skips the events step, which is about 838 s of the rebuild, so expect about 6–7 min `[guess: not timed since the redesign]`. A dev rebuild takes about 4 min. A run much longer than that is a sign to check the logs, not proof of a fault.

## 4. Re-run one month safely

```bash
docker compose exec -T spark spark-submit $J/build_history.py --dataset $DS --month 2026-03; echo "exit $?"
```

- It needs the tables from a full rebuild; without them it stops before writing (`MissingTableError`).
- It changes only month M in `events`, `order_lines`, `corrections_applied` and `rejects`. Other months' files are not rewritten (proved by `work/tests/check_month_equals_rebuild.py`, 8 of 8 months, and again after the Phase 5 change on dev and history).
- Month M of `events` is written by day: expect 28–31 files for it, one per day (2026-03: 31 files before and after, `evidence/final2_month_check.log`). A table that still holds month files from before the Phase 5 change gets day files for M only.
- **Shrink guard:** it stops before the overwrite if month M would end with fewer rows than it has now. The raw exports never change, so fewer rows means rows of M were filed outside the month's read set. Do not add `--allow-shrink` unless you know why the month should lose rows; write the reason in `knowledge/incidents.yaml` first.
- The month's own reconciliation runs at the end; the lift tables are rebuilt whole.
- To prove the month equals a full rebuild: `check_month_equals_rebuild.py capture-pre` before the run and `compare --month M` after it (see the script's header).

## 5. The schema gate stopped the run (a changed export)

The gate checks every raw file against its contract before anything is written. A stop here means **nothing was written**; the tables are still the last good run's.

1. Read the report. A failed gate writes `work/reports/schema_gate_<dataset>_failed.json` (a month run: `schema_gate_<dataset>_<month>_failed.json`), with the run id, every problem (the file, its contract, and the missing and unexpected `name:type` pairs) and the files that did pass. The same text is in the console and in `work/logs/build_history.log` (`FAIL schema gate`). The last good report, `schema_gate_<dataset>.json`, is left as it was. Check the run id in the failed report matches the run that stopped. Rehearsed by drill 2 (`postmortems/2026-12-18-drill2-changed-column.md`).
   Check nothing changed: `tools/table_history.py --dataset <ds> --last 2` (section 1); the current snapshots must equal the last good run's.
   To size what a silent read would have done, read the file with the production schema and count the NULLs in the changed column; `work/jobs/tools/drill2_silent_read.py` is the pattern (drill 2: 5,233 of 5,233 discounts NULL, GHS 39,191.45 hidden).
2. Do not edit, rename or move the file. It is evidence.
3. Decide with the data owner what the change means: a rename with the same meaning, a new type, a new column, or a broken export.
4. Change the contract in code only when the meaning is documented (an ADR, with the alternative). Then rerun and reconcile.
5. Until then the curated history stays at the last good run. Tell Adwoa which dates are not yet loaded.

## 6. Roll a table back to a known-good snapshot

Use this only when a run **finished** but its numbers are wrong and a rerun cannot fix it yet. A rollback is a write to the lake: agree it with the owner first.

1. Find the last good snapshot:
   ```bash
   sql "SELECT made_current_at, snapshot_id FROM lake.$NS.order_lines.history ORDER BY made_current_at DESC LIMIT 10"
   ```
   The `reconciliation` rows of the run that wrote it must have 0 unbalanced.
2. **Roll back every table that run wrote, not just one.** The tables depend on each other (order lines take their time from events; the lift reads both; rejects and reconciliation balance against them). One table rolled back alone leaves the others out of step, and the next reconciliation fails.
   ```sql
   CALL lake.system.rollback_to_snapshot('kk.order_lines', <snapshot_id>);
   ```
3. Snapshots older than the last 5 are expired by maintenance and cannot be rolled back to. The tag `before_corrections` is kept: `SELECT ... FROM lake.kk.order_lines VERSION AS OF 'before_corrections'` reads the order lines before Finance's corrections.
4. Reconcile (section 7). Then find and fix why the run was wrong, and rerun.

**Rehearsed on dev, 2026-12-18** (`bash work/jobs/rehearse_rollback.sh`, log `evidence/phase7_rollback_rehearsal_dev.log`, report `work/reports/rollback_rehearsal_dev.json`): golden check PASS, capture of all 10 tables (snapshot, schema id, partition spec), a month run of 2026-02, then `rollback_to_snapshot` on the 6 tables that run changed (`events`, `rejects`, `order_lines`, `reconciliation`, `promo_windows`, `promo_performance`). All 10 tables came back to the captured snapshot, schema and spec, and the golden check passed again. The whole rehearsal took 3 min 50 s on 4 CPU / 6 GB. The `before_corrections` tag still pointed at the step-3 snapshot under `main`. A rollback leaves the rolled-back files on disk until snapshot expiry and orphan removal (section 7).

**Unverified on the history.** This section has been run on dev only. On the history, `rollback_to_snapshot` itself is the same call, but its time, and whether a month run there changes exactly the same 6 tables, have not been checked. To verify it, repeat the dev rehearsal on a copy of the history, never on `lake.kk` itself: `work/jobs/rehearse_rollback.sh` is written for dev only, so it would first need a dataset argument.

## 7. After any recovery: reconcile and clean up

1. **Reconcile.** Every run reconciles itself, and fails if anything does not balance. Check its rows:
   ```bash
   sql "SELECT source, data_month, raw_rows, curated_rows, rejected_rows, rejected_by_reason FROM lake.$NS.reconciliation WHERE run_id = '<run_id>' AND NOT balance_ok"
   ```
   Zero rows is the pass. The log line `gate mismatches none; row ids {...}` must show every count 0, including `files_unbalanced` for events.

   **How events are reconciled in a full build** (ADR-003, amendment): each raw file's row count from its footer is compared with five numbers of what landed from that file (row count, sum and sum of squares of row positions, minimum, maximum), in the curated table plus rejects. Only a file that does not match is checked row by row. That catches any lost or doubled row, but not three errors in one file that happen to cancel out. So **after a killed events write, or a change to the events code, rerun the rebuild with `--deep-reconcile`**: it checks every file row by row. On dev it made the reconcile step 115.5 s instead of 31.1 s (drill 1 recovery, `evidence/drill1_dev_recovery_run.log`; `evidence/step4_rebuild_dev.log`). On the history it made the reconcile step 468.3 s instead of 121–129 s (about 6 minutes more), and the whole rebuild about 24.5 minutes (run 20261218T071040Z-0784839e, 4 CPU / 6 GB, every count 0; `evidence/phase7_deep_reconcile_history.log`). A month run always checks its month row by row.
   ```bash
   docker compose exec -T spark spark-submit $J/build_history.py --dataset $DS --deep-reconcile; echo "exit $?"
   ```
   For a full rebuild, the HTML page is `work/jobs/reconcile_report.py --dataset $DS --log <log of the run>` (copy the result to `reports/`).
2. **Orphan files.** A killed write leaves data files no snapshot names. They are harmless (no query reads them) and cost only disk. Iceberg refuses to delete orphans younger than 24 hours, because a write still running has files no snapshot names yet. So:
   ```bash
   docker compose exec -T spark spark-submit $J/maintain_tables.py --dataset $DS --dry-run   # lists candidates, changes nothing
   ```
   and run it without `--dry-run` at least 24 hours after the failed run, while no other job is writing. Why wait: Iceberg's `remove_orphan_files` refuses an age under 24 hours, because a shorter age could delete files a write still running needs. **Drill 1 on dev (done 2026-12-19: 312 orphans, 16,411,023 bytes, removed; `evidence/inc003_orphan_removal_dev.txt`):** on or after 2026-12-19 02:24 UTC, `bash work/run/08_maintain.sh dev`; record the orphans removed and the bytes freed in a new evidence file, CLAIMS.md, the drill 1 post-mortem (close its action), REQUIREMENTS R26 and INC-003. It fails the run if any table's data or tag would change.
3. **Log it.** Append the incident to `knowledge/incidents.yaml` (schema at the top of that file) and, within a day, write a blameless post-mortem in `postmortems/`. Add here anything this runbook got wrong.

## 8. The Phase 5 change: what it changes for recovery

**What was changed** (2026-12-16, both metadata only, no data file rewritten: `evidence/phase5_history_run.log`, checks A3 and A4):
- `events`: `REPLACE PARTITION FIELD months(event_ts) WITH days(event_ts)` (`work/jobs/ddl/events_partition_by_day.sql`).
- `order_lines`: `ADD COLUMNS (correction_reason STRING)` (`work/jobs/ddl/order_lines_add_correction_reason.sql`).

Both are applied by the jobs themselves, after the table exists, and skipped when already done. So a rebuild after a loss, or on an empty catalog, ends in the same state. There is nothing extra to run.

**Was the change applied?** (checked read-only on history, 2026-12-16: `days(event_ts)`, 27 month files and 28 day files, 1,884 reasons; `evidence/phase6_runbook_section8_check.txt`)
```bash
sql "DESCRIBE TABLE lake.$NS.events" | sed -n '/# Partitioning/,$p'      # Part 0 should be days(event_ts)
sql "SELECT spec_id, count(*) FROM lake.$NS.events.files GROUP BY spec_id"   # 0 = month files, 1 = day files
sql "SELECT count(*) FROM lake.$NS.order_lines WHERE correction_reason IS NOT NULL"   # equals corrections applied
```

**Maintenance with two specs (fixed 2026-12-18).** While `events` holds files of both specs, maintenance compacts each spec into itself, so it never moves an old month to days. Before the fix it also rewrote every month-spec file, single-file months included: on the history that took 613.8 s instead of about 213 s. It now compacts one spec and one month at a time, so a month that already has one file is left alone (`runtime_report.md`, "Mid-lab change: maintenance with two partition specs"). If an older copy of the code runs, it is slow, not wrong: let it finish.

**Rolling the change back.** Do this only if the owner asks for it. These are writes to the lake, and none of them has been rehearsed `[guess]`.
1. **Revert the code first.** The jobs re-apply the change on their next run. So without a code revert, a rollback lasts until the next run. Revert commit `fd5370d` (Phase 5 code) on a branch, and keep the tests.
2. **Partitioning back to months:**
   ```sql
   ALTER TABLE lake.kk.events REPLACE PARTITION FIELD days(event_ts) WITH months(event_ts);
   ```
   New writes go by month again. Files already written by day stay readable as they are, until their month is rerun.
3. **The column:**
   ```sql
   ALTER TABLE lake.kk.order_lines DROP COLUMN correction_reason;
   ```
   This is metadata only. The reasons stay in `corrections_applied.reason`, so nothing is lost.
4. A snapshot rollback (section 6) does **not** undo either change `[med]`: Iceberg keeps the table's current schema and partition spec when the main branch moves to an older snapshot.
5. Rerun the affected month or the order lines (section 3), then reconcile (section 7).

## Known gaps

- Closed 2026-12-18: `rollback_to_snapshot` was rehearsed on dev across every table a month run writes (section 6). It has not been run on the history.
- Closed by drill 1: section 1 now has one command for every table's state (`tools/table_history.py`). Whether a given run finished is still read from its log and the `reconciliation` rows (two checks).
- Closed 2026-12-18: `--deep-reconcile` measured on the history, reconcile 468.3 s (section 7).
- Section 8's rollback of the Phase 5 change has not been run, and the claim that a snapshot rollback keeps the current spec and schema is `[med]`.

## Changelog

| Date | Change | Why |
|---|---|---|
| 2026-12-19 | Section 6: marked unverified on the history, with how to verify it on a copy | The professional hygiene review asked for the runbook itself, not only the README, to say the rollback was rehearsed on dev only. |
| 2026-12-19 | Section 7: drill 1 dev clean-up marked done | Student ran `bash work/run/08_maintain.sh dev`: 312 orphans removed, data unchanged (`evidence/inc003_orphan_removal_dev.txt`). |
| 2026-12-18 | Section 7: `--deep-reconcile` time on the history (468.3 s reconcile, about 24.5 min rebuild); known gap closed | Student run B5 (`evidence/phase7_deep_reconcile_history.log`). |
| 2026-12-18 | Section 6: rollback rehearsed on dev, 10 of 10 tables back to the captured state; known gap closed | Rehearsal B3 (`evidence/phase7_rollback_rehearsal_dev.log`). |
| 2026-12-18 | Section 8: maintenance with two specs now compacts per spec and month (fix tested first) | The cause of the slow two-spec maintenance was confirmed in a throwaway catalog and fixed. |
| 2026-12-18 | Section 5 step 1: a failed gate now writes `schema_gate_<dataset>_failed.json`; section 2: a full build loads events before products and promotions, so a kill in the events write leaves them untouched | Drill 1 and drill 2 follow-ups, actions taken (PHASES 7.p7) |
| 2026-12-18 | Drill 2: section 5 step 1 now says where the gate's message is when it fails (no report file), how to check nothing changed, and how to size a silent read | Step 1 pointed at a report a failed gate never writes (`postmortems/2026-12-18-drill2-changed-column.md`). Steps 2-5 held. |
| 2026-12-18 | Drill 1: section 1 gets the all-tables state command (`tools/table_history.py`) and the `.inprogress` event log note; section 2 gets the "stopped after reference" row; section 7 gets the `--deep-reconcile` time on dev | Gaps found by drill 1 (`postmortems/2026-12-18-drill1-killed-events-write.md`). The recovery itself (section 3) worked as written. |
| 2026-12-17 | Redesign: new timings (final redesign series); `--deep-reconcile` and how the per-file reconcile works (section 7); every event file by day; the write properties in step 3 | STEPs 3–4 changed the events step and its reconcile; the old timings were 31 and 5 min. |
| 2026-12-16 | Phase 5: new section 8 (check, maintenance limit, rollback of the change); day files in a month run; new timings; steps 3-5 name the migrations | The mid-lab change passed on dev and history (`evidence/phase5_history_run.log`); maintenance with two specs was slower than expected. |
| 2026-12-16 | `spark-sql` checked; added the `refs` query (where `before_corrections` points) | The draft marked `spark-sql` untested; it works, `evidence/phase6_runbook_sparksql_check.txt`. |
| 2026-12-16 | First draft | Phase 3 closed; drills can start any time. Includes the INC-001 lesson: a corrections failure leaves `order_lines` uncorrected but tagged; rerun from `order_lines`. |
