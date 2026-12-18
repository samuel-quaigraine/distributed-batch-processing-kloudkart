# ADR-003: Duplicates are rejected with a reason, and Finance's corrections are merged once on a tagged snapshot

- **Current state (2026-12-18):** Each repeated event and re-exported order line is rejected with a reason code, and the first or latest copy is kept. Finance's corrections are merged once, on an order-lines snapshot tagged `before_corrections`, and every corrected line carries Finance's reason. A raw file whose columns do not match stops the whole run before anything is written (amendment "A changed export stops the whole run").
- **Status:** Accepted (approved by the student, 2026-12-16). Amended by the mid-lab change (Phase 5, decision 5.1): the corrections `MERGE` also sets `correction_reason`. Amended by the redesign (2026-12-17, STEPs 3 and 4): the same duplicate rule is now computed in one shuffle, and event rows are reconciled by per-file fingerprints (section "Amendment: the redesign").
- **Date:** 2026-12-16
- **Decision owner:** the data engineer. The student approved the duplicate rules (decisions 2.4–2.6) and the order-line rules (3.1–3.2) on 2026-12-15, and the correction rules (4.1–4.10) on 2026-12-15, with the review fixes (4.11) on 2026-12-16. The decision numbers refer to `PHASES.md`.

## Context

Three problems in the raw exports change the promotion numbers if they are handled wrongly (`data_findings.md`):

| Finding | What it is | Rows | Effect if left in |
|---|---|---|---|
| F-01 | The November 2025 order export was delivered twice: `export_date=2026-01-05` repeats the 2025-12-02 file. 189,799 lines are identical; 31,012 differ only in `status`, every one from `pending` to a final status. | 220,811 order lines | Black Friday 2025 reads 30,064 lines instead of 15,032, and its baseline doubles too. |
| F-05 | New-platform events repeated in February 2026, every pair identical (`same_id_different_content: 0`). | 429,495 events | The comparison days of FS2602A (12 Feb) and FS2602C (11 Feb) are doubled, which lowers both sales' lift. No repeat falls inside a sale window. |
| F-03 | Finance's list of 1,891 corrections to app promotion lines recorded with no discount. 5 match no line, and 2 repeat a line with the same value. | 1,884 lines, GHS 347,582.51 | FS2603A's net revenue and lift are overstated by up to GHS 307,125.81, about 14%. |

The brief asks "how duplicates and corrections are applied" (the lab brief, line 81). The rubric asks that corrections be "merged safely including the awkward rows", with "before/after by time travel" (the grading rubric, criterion 3).

## Decision

1. **Events:** keep one row per `event_id`: the first delivered copy, which is the lowest (`source_file`, `source_row`) (2.4). Every other copy goes to `rejects` as `DUPLICATE_EVENT`, with a pointer to the kept copy. Rows with a NULL `event_id` or `event_ts` are rejected first as `INVALID_VALUE`, so an invalid copy never displaces a valid one (2.5). Duplicates are found across both platforms at once, because old and new IDs cannot collide (2.6).
2. **Order lines:** keep one row per (`order_id`, `line_no`): the copy from the latest `exported_at` (3.1). The older copy goes to `rejects` as `REEXPORT_DUPLICATE`, with the superseding row and the status change in the detail. A tie on `exported_at` between two valid copies stops the run, because nothing says which copy is current. NULL keys are rejected before ranking (3.2).
3. **Corrections:**
   - Tag the order-lines snapshot just written as `before_corrections` (4.1). A tag survives snapshot expiry, so the "before" view stays queryable after maintenance.
   - Apply every valid correction in **one `MERGE`** on (`order_id`, `line_no`) that sets only `discount_ghs` (4.7) and, since the mid-lab change, `correction_reason`: Finance's own reason text, exactly as written (5.1). The correction replaces the old discount, rather than adding to it (4.6).
   - Corrections always run straight after the order lines, in the same run (4.2).
   - Record one `corrections_applied` row per corrected line, with the discount before and after, Finance's reason and the raw row (4.8).
4. **Every awkward row has a fixed rule** (4.5, 4.11):

| Awkward row | Rule | In the data |
|---|---|---|
| matches no line | `NO_MATCHING_LINE` in `rejects`, reported to Finance | 5 (GHS 1,136.00) |
| same line, same value twice | applied once; the extra row is `REPEATED_CORRECTION` | 2 |
| same line, different values | **stop the run**: all were raised the same day, and nothing says which value Finance meant | 0 |
| targets a line duplicated by F-01 | applies to the kept (newest) copy; superseded copies in `rejects` are never touched | 0 |
| discount above the line's value | `INVALID_VALUE` | 0 |
| equals the current discount | `NO_CHANGE` (nothing to apply) | 0 |
| line already has a non-zero or NULL discount | **stop the run**: replace versus add is unsettled (`ASSUMPTIONS.md` A8) | 0 |
| value that is not digits with at most 2 decimals | `INVALID_VALUE`: a silent cast would round it | 0 |

5. **Checks that fail the run** (4.9, 4.11):
   - 1,891 = applied + rejected, by reason.
   - By time travel from the tag, exactly the applied lines differ, and each one matches its `corrections_applied` row.
   - Only `discount_ghs` and `correction_reason` changed; a hash of every other column is unchanged.
   - Every corrected line's `correction_reason` equals its `corrections_applied.reason`; every other line keeps the reason it had (`reason_mismatches` = 0, added in Phase 5).
   - The row count is unchanged, and the total discount rises by exactly the applied sum.
   - Afterwards, no promotion line except FREEGIFT has a discount of 0.

**Result on the history** (run 20261216T024947Z-b00b6fc1; equal in the full rebuild 20261216T043530Z-523e3555; `evidence/phase3_step4_state_history.txt`):
- 1,884 lines were corrected in one commit.
- Total discount GHS 113,329,123.69 → 113,676,706.20.
- Net revenue GHS 6,359,239,344.68 → 6,358,891,762.17 (−347,582.51).
- Only March 2026 differs between the tag and the current table.

Both versions can be read with `VERSION AS OF 'before_corrections'`.

## Amendment: the redesign (STEPs 3 and 4, 2026-12-17)

The rules above are unchanged. What changed is how the events rule is computed and how event rows are reconciled. Both changes came from the event logs of the first final series: the duplicate check and its cache took about 550 s and spilled to disk, and the reconcile re-read every raw row and spilled 1,190 MB (`evidence/final_root_causes.md`).

**STEP 3: the events rule in one shuffle** (`work/jobs/steps/dedupe_events.py`):
- Each raw row carries `raw_key` = file number × 2^32 + row position (STEP 1). File numbers follow path order, and the run stops if they do not (`source_files.require_path_order`). So the lowest `raw_key` of an event id is the lowest (`source_file`, `source_row`): the first delivered copy, exactly the rule in decision item 1. Probe P3 found 0 differences between the two keep rules on dev and on the history.
- Valid rows are sent to one task per day, then grouped by the day and every business column. Each group keeps `min(raw_key)` and its row count. That is one shuffle, with no sort and no cache.
- **Precondition:** this keeps one row per event id only if every copy of an id is identical in every business column. Checked on the raw data: 107,493,893 distinct business rows for 107,493,893 distinct ids on the history, and the same on dev (`evidence/step3_precondition_dev.txt`, `evidence/step3_precondition_history.txt`). F-05 already said every pair is identical.
- The rejected copies still come from ranking only the repeated-id candidates (fix 2a), so their `reason_detail` still names the kept copy.
- **Proof that nothing changed:** every raw event has the same outcome as the rank-everything rule on dev (0 rows differ, `work/tests/check_classify_equals_reference.py` check 5, which also asserts 1 shuffle and 0 sorts in the plan). On the history, the golden check passed after the change (`evidence/gate3_golden_history.txt`).

**STEP 4: event rows reconciled per file** (`work/jobs/steps/file_fingerprints.py`, `reconcile_events.py`):
- The raw side is free: each file's row count from its Parquet footer, stored in `source_files`. A file of n rows has positions 0 to n−1. So its expected count, sum of positions and sum of squared positions are known by formula: n, n(n−1)/2 and (n−1)n(2n−1)/6. Its minimum and maximum are 0 and n−1.
- The landed side is one narrow aggregate: curated events plus event rejects, grouped by file, with the same five numbers.
- A file whose numbers match is balanced. Only a file that does not match is re-read and checked row by row with the old exact join. `--deep-reconcile` runs the exact join on every file.
- **Tested both ways:** on dev it gives the same answer as the old exact join on every file, and it catches a dropped row (`missing` 1) and a doubled row (`written_twice` 1) (`evidence/step4_test_after.txt`, `work/tests/check_reconcile_fingerprints.py`).
- **Known limit:** three coordinated errors in one file can keep all five numbers equal. For example, positions {1, 5, 6} lost while {2, 3, 7} land twice gives the same count, sum and sum of squares. The unit test records this case (`work/tests/check_file_fingerprints.py`). Such errors need a bug that moves rows inside one file in a matched way. The month runs and `--deep-reconcile` still use the exact join.

**Measured** (history, 4 CPU / 6 GB, `runtime_report.md`, "Redesign of the events step"):
- STEP 3: events step median 1,308.2 → 818.9 s; the cache stage and its disk writes are gone.
- STEP 4: reconcile median 313.1 → 134.1 s; its 1,190 MB spill is gone; 0 unbalanced files in every run since.

## Amendment: a changed export stops the whole run (drill 2, 2026-12-18)

- **Context:** drill 2 delivered an order export whose `discount_ghs` column was renamed `discount_amount_ghs`. The schema gate compares every raw file with its declared schema before anything is written, and stopped the run 2.7 s after start (`postmortems/2026-12-18-drill2-changed-column.md`).
- **Decision:** any file that does not match its schema stops the whole run, with nothing written. A failed gate writes `schema_gate_<dataset>[_<month>]_failed.json` naming every file and column (PHASES 7.p7). The data owner decides the fix; then the month is rerun.
- **Alternative A, set the file aside and load the rest** (a `SCHEMA_MISMATCH` reject reason per row): attractive because every other file still loads. Rejected: the month that file belongs to would be published half-loaded, and Adwoa would see lower sales with no one having decided that. Raw files cannot be moved aside either: they are evidence (the lab's hard rules, rule 4).
- **Alternative B, read it anyway with the declared schema:** measured in drill 2. 5,233 of 5,233 discounts read as empty, hiding GHS 39,191.45 of discount on 305 promotion lines (`evidence/drill2_dev_silent_read.txt`). Rejected: a wrong number that looks right.
- **Cost if wrong:** a stopped run delays the history by one export until someone decides; the previous tables stay as they were. If late or changed files become frequent, the recommendation becomes alternative A, with the affected month marked incomplete for Adwoa.

## Alternatives considered

### Alternative A: keep every copy and flag repeats, instead of rejecting them

- **How it would work:** a `is_duplicate` column; every query adds `WHERE NOT is_duplicate`.
- **Why it is attractive:** nothing leaves the curated table.
- **Why rejected:** one forgotten filter doubles Black Friday 2025 (30,064 lines instead of 15,032). The rejects table already keeps every raw row, with its reason and a pointer, so nothing is lost.

### Alternative B: for a re-exported line, keep the earliest export

- **How it would work:** the first delivery wins, as for events.
- **Why it is attractive:** one rule for both sources.
- **Why rejected:** the newer export carries the settled status (`ASSUMPTIONS.md` A2). Keeping the earliest copy leaves 31,012 lines `pending`, which in fact became 28,123 delivered, 1,751 cancelled and 1,138 returned. Under ADR-001, pending counts as revenue, so the 2,889 lines that were cancelled or returned would be counted as earned.

### Alternative C: de-duplicate events on the whole row, not on `event_id`

- **How it would work:** drop rows that are identical in every column.
- **Why it is attractive:** it can never merge two different events.
- **Why rejected:** here it gives the same result (every pair is identical). But a repeat whose content changed, for example a retried event with a new timestamp, would then count twice. Keying on `event_id` treats it as one event, and the `rejects` payload keeps the other copy for inspection.

### Alternative D: rewrite the whole order-lines table with corrected values, instead of a `MERGE`

- **How it would work:** recompute every line with the corrections joined in, and overwrite.
- **Why it is attractive:** one simple overwrite, and no `MERGE` planning issues (INC-001 was a `MERGE` planning failure).
- **Why rejected:** the table history would show a full rewrite, not a one-change diff, so "what did the corrections change" could no longer be read from the table's own history. The `MERGE` rewrote 1 data file of 24 on dev.

### Alternative E: on a conflict, take the larger (or the later) value

- **How it would work:** choose a value instead of stopping.
- **Why it is attractive:** the run never stops on Finance's data.
- **Why rejected:** all 1,891 rows were raised on 2026-09-18, so "later" means nothing. Either choice would change revenue silently, in the direction that suits one side of the argument. There are 0 conflicts in the data. If one appears, a stop that names the line costs one conversation with Finance.

### Alternative G: no `correction_reason` column; read the reason from `corrections_applied`

- **How it would work:** Adwoa joins `order_lines` to `corrections_applied` on (`order_id`, `line_no`) when she needs the reason.
- **Why it is attractive:** no schema change and no write at all; the reason is already stored there.
- **Why rejected (5.1):** the brief asks that "every corrected line … say why it was corrected" (the lab brief, line 30). A column added with `ALTER TABLE … ADD COLUMNS` is metadata only, and the `MERGE` already rewrites the files that hold the corrected lines, so the column costs nothing beyond today's write.

### Alternative H: keep ranking copies with a window, but over fewer rows (fix 2a alone)

- **How it would work:** the state before the redesign: rank only the repeated-id candidates, cache the classified rows, then shuffle again by day for the write.
- **Why it is attractive:** already built and proved; no precondition on the data.
- **Why rejected (STEP 3):** the cache did not fit memory and the write needed a second full shuffle. The events step stayed at 1,303.7 s, longer than the whole 20-minute budget. The cost of STEP 3 is the precondition, which is checked on the data and would surface as a reconcile failure, not a wrong number (`runtime_report.md`, redesign section).

### Alternative I: keep the exact row-id anti join for every event row

- **How it would work:** the reconcile before STEP 4: re-read every raw row id and anti join it with the curated table and the rejects, both ways.
- **Why it is attractive:** it misses nothing. The fingerprint has a known blind spot (three coordinated errors in one file).
- **Why rejected as the default:** it took 313.1 s of a rebuild at the median and spilled 1,190 MB. The fingerprint gives the same answer on every file tested, catches every single dropped or doubled row, and falls back to the exact join wherever a file does not balance. The exact join stays available as `--deep-reconcile`, for a rebuild after a code change.

### Alternative F: add the correction to the existing discount, rather than replace it

- **Why rejected, for now:** every matched line has a discount of 0, so the two give the same total today (A8). The run stops on a line with a non-zero discount, so the choice is made by a person when it starts to matter, not silently.

## Consequences

- **What this buys:**
  - Every dropped row has a reason and a pointer, in `lake.kk.rejects`. The reconciliation balances to zero for every source and month (55 units, `reports/reconcile_report.html`).
  - Finance's change can be shown line by line, before and after, from the table itself.
  - A rerun gives the same tables: the tag moves to the new step-3 snapshot, and `corrections_applied` is rebuilt (proved by dev runs 1–3, `evidence/phase3_step4_fp_dev_run1.txt`, `evidence/phase3_step4_fp_dev_run2.txt`).
- **What this costs:**
  - Before tuning, the duplicate check sorted all 107.9 million events, which was 934 s of the 34-minute rebuild (`evidence/phase4_why_slow_rebuild_523e3555_stages.txt`, stages 28 and 30). Tuning fix 2a ranked only the events whose id hash repeats, and the redesign (STEP 3) folded the check into the write's own shuffle. The events step is now 837.8 s at the median of the final redesign series, with every raw event's outcome unchanged (`runtime_report.md`).
  - The repeated-hash count still spills 1,931 MB to disk on the history (about 55 s); it is the only spill left in the rebuild.
  - Known limit of fix 2a: the repeated hashes are broadcast to every task. At 0.4% repeats that is small. A bulk re-delivery, for example half a month sent twice, could exhaust memory and fail the run loudly; it cannot give a wrong answer (`work/jobs/steps/load_events.py`, `classify`).
  - The corrections are written as several commits (tag, `MERGE`, `corrections_applied`, rejects). A crash between them is repaired by a rerun from `order_lines` (`runbooks/recovery.md`, section 3).
  - Two stop rules can block the corrections on one bad row. That is deliberate.
- **What it costs the client if I am wrong:**
  - If the older order export were the truth, 31,012 statuses would be wrong; 2,889 of those lines would move out of revenue under ADR-001.
  - If the corrections were left out, FS2603A's window net revenue (GHS 2,254,721.63) and its lift (+2,736.0%) would each be up to GHS 307,125.81 higher, about 14%. No other promotion moves (`evidence/phase3_step5_findings_history.txt`).
  - If Finance meant "add" rather than "replace", nothing changes today, since every line had 0.
  - The 5 unmatched refunds (GHS 1,136.00) are not in any of our orders, so they change no promotion number.
- **What would make me revisit this:**
  - A re-export that changes prices or quantities, not only status: the newest copy would still win, but that needs a check with whoever produces the exports.
  - Conflicting corrections, or corrections to already-discounted lines (both stop today).
  - A repeat event whose content differs from the kept copy.

## What this survives

- **The next re-export of any month:** the rule is by key, whatever the file name.
- **A single-month reprocess:** only that month's corrections are re-applied, and the month equals the full rebuild (8 of 8 months, `work/tests/check_month_equals_rebuild.py`).
- **Maintenance:** `expire_snapshots` keeps tagged snapshots, so `before_corrections` stays readable (`evidence/phase3_step7_effect.md`, tag unchanged).
- **The mid-lab change** ("every corrected line says why"): done without a backfill. `ADD COLUMNS (correction_reason STRING)` rewrote no file (24 files and the main snapshot unchanged). The next corrections run filled 1,884 lines, equal to the 1,884 corrections applied, with 0 mismatches against `corrections_applied.reason` (`evidence/phase5_history_run.log`, checks A2–A4 and R3). Lines never corrected read NULL.
