# Why the targets are missed: root causes (final series, 4 CPU / 6 GB)

Evidence: evidence/final_rebuild_history_run2_tasks.txt (per task),
evidence/final_rebuild_history_run2_stages.txt and
evidence/final_month_history_2026-03_run2_stages.txt (per stage).
All 8 runs missed. The runs differ by <2%, so one run of each explains all of them.

## Full rebuild: 1,871 s (run 2) against 1,200 s

Where the time goes: events 1,307 s (70%), reconcile 306 s, everything else 258 s.
The CPU is not idle: every big stage uses the 4 cores ~100% of the time.
The job does too much work. Uneven tasks are not the problem.

### Root cause 1: caching all 107.9M classified events costs ~480 s (largest)
- load_events.py:175 persists the classified events: 22 columns,
  including the full source_file path on every row.
- The cache needs about 5.4 GB. Spark has 2.2 GiB for storage, so most of
  it is encoded, fails to fit, and is written to disk.
- Proof: the same 27 large raw partitions (same rows) go through two stages.
  - Stage 31 reads and classifies them for the duplicate check:
    328 CPU-s, longest task 17.3 s.
  - Stage 33 does the same, then fills the cache: 2,258 CPU-s,
    longest task 107.0 s, 125 s of garbage collection.
  - The difference, ~1,930 CPU-s (~480 s at 4 cores), is the cost of
    building the cache [high]. How it splits between building wide rows
    and encoding/disk writing is not measured [med].
- The cache is then read back 4 times (~5.4 GB each). Those reads are cheap
  (10-147 s); building the cache is the cost.

### Root cause 2: the write shuffles every column, 9.8 GB, to group rows by day: ~425 s
- Stage 37 (147 s) writes a 9,780 MB shuffle. Stage 40 (278 s, 28 tasks,
  1,097 CPU-s, 84 s GC) reads it back and encodes 730 Parquet files.
- About 87 bytes per row are moved, mostly the repeated source_file text.
  The final table stores the same rows in 1.75 GB (~16 bytes per row).

### Root cause 3: the raw events are read 3 times, plus the hash-count result computed twice: ~260 s
- Read 1, stage 27 (75 s): count the id hashes.
- Stages 29 and 30 (100 s window, 398 CPU-s): both aggregate the same
  107.9M hashes to find the 0.4% repeated ones. The same work runs twice
  (two broadcasts of one result), and each spills 1,931 MB to disk.
  This is where the 4.5 GB of new spill comes from [high].
- Read 2, stage 31 (83 s): fetch the duplicate candidates.
- Read 3, stage 33: everything else (and fills the cache, cause 1).

### Root cause 4: reconcile re-reads the raw data again: 306 s
- Its anti-join (stage 278) shuffles 215.8M rows (94 s, spills 1,190 MB).
  The raw files are read about 3 more times (stages 250, 259, 274/275).

### Not a cause
- Skew: the 27 large raw partitions (~3-5.3M rows each) are big because
  Spark packs the ~9,000 small raw files together. There are 27 big tasks
  for 4 cores, so the cores stay busy. The duplicate check (20 tasks,
  10.9/13.8 s) and the write (28 tasks, 39.8/49.0 s) are even.

## Month 2026-03: 290 s (run 2) against 180 s

| Step | s | Why |
|---|---|---|
| Spark start-up | ~9 | fixed cost |
| events | 68.9 | root cause 1 at month size: cache build, stage 6 (29.7 s, 4 tasks) |
| order lines | 39.5 | 14 small stages; many run 200 tasks on tiny data, ~2 s each |
| corrections | 75.0 | 31 sequential small jobs: classify and verify against all 5,089,479 lines, not just the month's |
| reconcile | 41.7 | 15 small stages |
| promotion lift | 49.3 | recomputes all 74 promotions over all 107.5M events (stages 353-354, 47 s) |

Root cause: two steps redo the whole history on every month run, and many
small Spark jobs each add ~2 s of fixed cost.

## Can it be fixed to reach the targets? Estimates [guess], none measured

| Fix | Saves (est.) | Effort |
|---|---|---|
| R1 Drop the big cache: decide duplicates first, write kept rows in one pass; rejects from the candidates plus a pruned out-of-history scan; counts from the tables | 400-480 s | 3-4 h + tests |
| R2 Compute the repeated-hash set once (stops the double work and its spill) | ~45 s | 0.5 h |
| R3 Write without the day shuffle (fanout writer) | 100-200 s | 1-2 h; risk of memory or many files (fix 4 failed on months) |
| R4 Reconcile by per-file fingerprints (fix 5) | 100-150 s | 2-3 h |
| M1 Corrections scoped to the month's lines | ~50 s | 2 h |
| M2 Recompute only promotions touching the month (fix 6) | ~30 s | 2-3 h |
| M3 Fewer shuffle partitions for month runs | 10-15 s | 0.5 h |

- Rebuild with R1-R4: about 1,100 s. Just under 1,200 s, if every estimate holds.
- Month with R1, M1-M3: about 180-190 s. Borderline.
- The brief's "margin for 3x growth": not reachable on 4 CPU / 6 GB [med].
  At the untuned 3x ratio (2.83x), even 1,100 s becomes ~3,100 s.
- Cost: ~12-15 h of changes and tests, plus ~3 h of timed reruns.

## Gate 1 result (redesign STEP 1, 2026-12-17): root cause 2 was misread

STEP 1 replaced the path text in every event row by `file_id` (int), `row_index` and `raw_key` (bigint).
Timed with `work/jobs/run_probes.sh gate 1` (history, 4 CPU / 6 GB, sleep off, 1 cold + 2 warm):

| | run 1 (cold) | run 2 | run 3 | median | final series median |
|---|---|---|---|---|---|
| whole rebuild, host wall s | 1,877 | 1,854 | 1,871 | 1,871 | 1,862.5 |
| events step s | 1,320.9 | 1,311.5 | 1,306.5 | 1,311.5 | 1,303.7 |
| reconcile step s | 299.6 | 287.3 | 297.8 | 297.8 | 305.0 |

Stage evidence, run 2 against final-series run 2 (`evidence/gate1_rebuild_history_run2_stages.txt`,
`evidence/final_rebuild_history_run2_stages.txt`):

| stage (same role) | final series | gate 1 |
|---|---|---|
| write shuffle, map side (37 → 41): shuffle write MB | 9,780 | 10,357 |
| write tasks (40 → 44): wall s / tasks / GC s | 278.4 / 28 / 83.6 | 266.8 / 30 / 108.8 |
| cache build (33 → 37): wall s / GC s | 566.8 / 125.3 | 542.9 / 104.6 |
| data written to events MB | 1,750 | 1,856 |

- The write shuffle did not shrink; it grew 5.9%. The root-cause claim that it was "mostly source_file text" is wrong `[high]`.
- Likely reason `[med]`: Spark compresses shuffle blocks (`spark.shuffle.compress`, default true). One path repeats
  across thousands of adjacent rows, so it compressed to almost nothing; `row_index` and `raw_key` are distinct on every
  row and do not compress. The table on disk grew 6% for the same reason.
- Correctness is unchanged: `check_golden --dataset history` PASS (`evidence/gate1_golden_history.txt`), all balances OK, row ids 0/0/0.
- Kept anyway: `raw_key` is the integer STEP 4 needs for per-file fingerprints (count plus sum of raw_key), which replace the 287–300 s raw re-read in reconcile.

## Gate 2 result (redesign STEP 2 plus read splits, 2026-12-17): no gain

Two changes since gate 1:
- STEP 2: the repeated id hashes are aggregated once and kept with `localCheckpoint`.
- Read splits as session config: `spark.sql.files.maxPartitionBytes=16m` and `spark.sql.files.openCostInBytes=1m` (`work/jobs/config.py`).

Timed with `work/jobs/run_probes.sh gate 2 1` (history, 4 CPU / 6 GB, sleep off, one run).
Wall time 1,909 s, against the gate 1 median 1,871 s. Golden check PASS (`evidence/gate2_golden_history.txt`).

| Stage (events step unless noted) | Gate 1 run 2 | Gate 2 run 1 |
|---|---|---|
| Raw read: tasks, slowest task, wall | 303, 19.2 s, 86.5 s | 689, 4.7 s, 86.2 s |
| Hash count: stages, wall, disk spill | 2 stages, 46.0 + 95.0 s, 1,931 MB each | 1 stage, 62.9 s, 1,931 MB |
| Cache build: wall, slowest task, GC | 542.9 s, 98.0 s, 104.6 s | 552.7 s, 24.0 s, 99.0 s |
| Write shuffle: MB, wall | 10,357 MB, 161.0 s | 10,357 MB, 154.4 s |
| Write tasks: wall, GC | 266.8 s, 108.8 s | 266.6 s, 87.8 s |
| Events step | 1,311.5 s | 1,308.2 s |
| Reconcile step | 287.3 s | 328.9 s |
| Reconcile spill stage: wall, disk spill | 93.3 s, 1,190 MB | 118.4 s, 1,190 MB |

What this shows:
- STEP 2 worked as designed: the hash count runs once, not twice. That saved about 78 s of stage time.
- The read splits removed the slow read tasks (19.2 s → 4.7 s), but the read stage was not the limit: its wall time did not move.
- The saved time did not reach the wall clock. The cache build (about 550 s) and the write (about 420 s) still dominate the events step. STEP 3 removes the cache and one of the two shuffles.
- Reconcile was 41.6 s slower, with 689 instead of 303 read tasks in its scans [med]. STEP 4 replaces those scans.
- Decision: keep the read settings for gate 3, so that gate 3 differs from gate 2 by STEP 3 alone.

## Gate 3 result (redesign STEP 3, 2026-12-17): −26%, still over target

STEP 3 removes duplicates in one shuffle: rows go to one partition per day, are grouped by every business column, and the first copy in path order is kept (`min(raw_key)`).
It also drops the cache and writes with `write.distribution-mode=none` plus fanout.
Precondition: copies of an event id are identical in every business column (`evidence/step3_precondition_{dev,history}.txt`, PASS on both).

Timed with `work/jobs/run_probes.sh gate 3` (history, 4 CPU / 6 GB, sleep off).

| Run | Wall | Events step | Reconcile |
|---|---|---|---|
| 1 (first) | 1,429 s | 827.1 s | 332.6 s |
| 2 | 1,384 s | 818.9 s | 313.1 s |
| 3 | 1,334 s | 815.4 s | 285.7 s |
| **Median** | **1,384 s** | **818.9 s** | **313.1 s** |

Golden check PASS (`evidence/gate3_golden_history.txt`). Events table: 730 data files for 730 day partitions (`evidence/gate3_files_history.txt`).

| Events step stage | Gate 2 run 1 | Gate 3 run 2 |
|---|---|---|
| Read plus id hash | 86.2 s | 90.1 s |
| Hash count (STEP 2): wall, disk spill | 62.9 s, 1,931 MB | 50.9 s, 1,931 MB |
| Extra read for the cache plus cache build | 116.2 s + 552.7 s | gone |
| Shuffle, map side: wall, MB | 154.4 s, 10,357 MB | 165.8 s, 8,917 MB |
| Group and write: wall, tasks, disk spill, GC | 266.6 s, 30 tasks, 0, 87.8 s | 381.8 s, 169 tasks, 0, 52.1 s |
| Rejects pass | 24.6 s | 82.3 s + 34.4 s |

What this shows:
- Removing the cache saved about 490 s in the events step. The memory warnings are gone.
- Grouping in the write stage costs about 115 s more than the plain write, as expected.
- The rejects pass now reads the raw data again (82.3 s); before, it read from the cache.
- Left to cut for the 1,200 s target: 184 s. The largest single piece outside events is reconcile (median 313.1 s, with a 110.8 s stage that spills 1,190 MB to disk). STEP 4 targets it.

## Gate 4 result (redesign STEP 4, 2026-12-17): reconcile −60%, rebuild median 1,254 s

STEP 4 checks event row ids per file: the raw side is the footer row count in `source_files` (positions 0..n-1),
the landed side one narrow aggregate of curated events plus rejects. The exact row-id join runs only for a file
that does not balance (`--deep-reconcile`: every file). Tests: `evidence/step4_test_{before,after}.txt`.

Timed with `work/jobs/run_probes.sh gate 4` (history, 4 CPU / 6 GB, sleep off). Golden check PASS (`evidence/gate4_golden_history.txt`).

| Run | Wall | Events step | Reconcile | Group-and-write stage |
|---|---|---|---|---|
| 1 (first) | 1,154 s | 784.8 s | 116.7 s | 351.1 s |
| 2 | 1,254 s | 849.1 s | 134.1 s | 416.6 s |
| 3 | 1,384 s | 953.3 s | 143.7 s | 448.4 s |
| **Median** | **1,254 s** | **849.1 s** | **134.1 s** | **416.6 s** |

What this shows:
- Reconcile fell from a median of 313.1 s to 134.1 s. Its 1,190 MB spill stage is gone; the only stage that still spills in the whole rebuild is the hash count (1,931 MB, 52–69 s).
- The rebuild median is 54 s over the 1,200 s target; run 1 was 46 s under it.
- Runs 1 to 3 used the same stages and task counts, yet every events stage got slower (read 86.6 → 95.3 s, shuffle 157.0 → 201.2 s, write 351.1 → 448.4 s, rejects 76.2 → 98.4 s). A uniform slowdown with an unchanged plan points at the host, not the job: heat, or the Docker disk image growing about 2 GB per run (`lake_free` 879 → 877 → 875 GB) [guess]. Gate 3's runs moved the other way (1,429 → 1,334 s), so the spread is noise of about ±10%, not a trend.


## Final redesign series (final2, 2026-12-17): rebuild median 1,217 s, month median 278 s

Run with `SERIES=final2 REBUILDS=3 MONTH_RUNS=3 work/jobs/run_final_series.sh` at commit `de07d35`, history, 4 CPU / 6 GB, sleep off, 15:08–16:25 UTC. The container was restarted just before, so rebuild run 1 is the first run. Every run reconciled (0 unbalanced files). Golden check PASS on the tables left after the month runs (`evidence/final2_golden_history.txt`). Compare check PASS: the month equals the rebuild in every group, and the other 23 months kept the same snapshot content (`evidence/final2_month_check.log`).

| Rebuild run | Wall | Events step | Group-and-write stage | Reconcile |
|---|---|---|---|---|
| 1 (first) | 1,217 s | 837.8 s | 386.1 s | 128.8 s |
| 2 | 1,145 s | 788.4 s | 377.9 s | 121.1 s |
| 3 | 1,240 s | 877.4 s | 441.2 s | 123.4 s |
| **Median** | **1,217 s** | **837.8 s** | **386.1 s** | **123.4 s** |

| Month 2026-03 run | Wall | Events | Order lines | Corrections | Reconcile | Promotion lift |
|---|---|---|---|---|---|---|
| 1 (first) | 277 s | 66.5 s | 34.8 s | 72.5 s | 44.4 s | 41.8 s |
| 2 | 282 s | 65.0 s | 39.0 s | 71.9 s | 42.2 s | 45.8 s |
| 3 | 278 s | 64.7 s | 38.4 s | 70.2 s | 40.9 s | 46.5 s |
| **Median** | **278 s** | **65.0 s** | **38.4 s** | **71.9 s** | **42.2 s** | **45.8 s** |

What this shows:
- Full rebuild: median 1,217 s against the 1,200 s target, missed by 17 s (1.4%). Run 2 (1,145 s) was under it. Against the first final series (median 1,862.5 s) the redesign cut the rebuild by 34.7%.
- The run-to-run spread is again about ±4% with the same stages and task counts; the group-and-write stage alone moved 377.9 → 441.2 s. A median 17 s over the line is inside that spread, so the honest verdict is "at the target, not under it with margin" [high for the numbers, med for the reading].
- The only spill left in the rebuild is the hash-count stage (stage 32, 20 tasks, 1,931 MB to disk, 52.7–56.2 s). The month runs spill 0 MB in the events step.
- One month: median 278 s against 180 s, missed by 98 s; the first series' median was 294 s (−5.4%). STEP 5 (month speed-up) was skipped by decision. Two whole-history steps take 117.7 s of the median: corrections re-applies and verifies all 1,884 corrections over every order line (71.9 s), and promotion lift reads all 107.5 M events rows to rebuild the 74-promotion table (45.8 s, stage 363 reads 107.5 M rows). Both are kept in the month run on purpose: a corrected month must leave the correction audit and the promotion table consistent with the rebuild. Scoping both to the month is the next step; the month-scoped steps alone (events, order lines, reconcile) take 145.6 s at the median [high for the step times; that scoping would reach the target is a guess].
