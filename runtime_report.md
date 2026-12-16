# Runtime report

**Status:** 2026-12-16. Covers the single-machine baseline (Phase 2) and the untuned Spark build (Phase 3), with the reasons it is slow. Tuning (Phase 4) adds its rows to "Before / after"; the 3× runs add theirs to "Results".

## Target

| Target | Source | Status before tuning |
|---|---|---|
| Full rebuild of the curated history in **< 20 min** (1,200 s), with margin for 3× growth | `context/lab_brief.md`, line 26 | **missed:** 34 min 4.6 s (2,044.6 s) |
| One month reprocessed alone in **< 3 min** (180 s), other months untouched, with margin for 3× | same line | **missed:** 292–326 s |
| Where and why Adwoa's Pandas script fails: peak memory and the largest scale it survives | brief line 83; rubric criterion 1 | **done** |
| The same question answered by a single-machine alternative that was actually run | brief line 81; rubric criterion 5 | **done** at 1× and 2× (the analyst's logic); like-for-like (DuckDB, corrected) **done at 1× and 3×**: 221.6 s and 648.6 s on 2 CPU / 2 GB |
| The pipeline at 3× today's volume | brief line 28 | **Spark measured:** 96 min 36 s untuned, correct (lift identical to 1×) |

## Method

- **Hardware:** Windows 11, 32 GB RAM; Docker Desktop on WSL 2 with 8 CPUs and 15.5 GiB for Docker (`evidence/phase0_limits.txt`).
- **Pinned limits, beside every figure below:**
  - Spark: 4 CPUs, 6 GiB, no swap, checked three ways (`docker inspect`, the cgroup, the JVM). The Spark driver has 4 GB of it, local mode, `defaultParallelism` 4.
  - Pandas "laptop": 2 CPUs, 2 GiB, no swap (`docker-compose.yml`); every killed run hit the 2,048 MiB limit.
- **Versions:** Spark 4.1.2, Iceberg 1.11.0, Python 3.13.14, image `pyspark-notebook:2026-07-13`.
- **Pandas and the alternative:** `work/jobs/measure_laptop_run.sh <engine> <dataset> <scale> <first|repeat> <n>`. Timed from process start to process exit. Peak memory is the script's own resident peak (`ru_maxrss`, via `work/jobs/peak_rss_launcher.py`). The container's counter also counts file cache, so it is not used for peaks. One first run, then 3 repeats; the median and worst of the repeats are reported. The analyst script is unchanged (its sha256 is checked before and after every run).
- **Spark:** `time` on the host around `spark-submit work/jobs/build_history.py`, so wall time includes Spark start-up. Step times come from the job's own step logger (`work/logs/build_history.log`). Laptop sleep was off, and the Windows event log shows no standby inside any reported run.
- **Why it is slow:** the Spark event log of each run, parsed per stage by `work/jobs/tools/eventlog_stages.py` (step boundaries in `evidence/phase4_eventlog_steps_*.txt`): stage time, tasks, the median and longest task, shuffle, spill, GC.
- **Every run** is in `evidence/measurements.csv` (Pandas and the alternative) or `CLAIMS.md` (Spark), with its log.

## Results

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---|---|---|---|---|
| Analyst script, full history (1.0), 2 CPU / 2 GB | 3 | killed | killed | killed at 29.0–37.0 s, exit 137 | no: never finishes |
| Analyst script, scale 0.02 (2.17M events), 2 CPU / 2 GB | 1 first + 3 repeats | 41.7 s | 46.3 s (= worst, 3 runs) | 46.3 s; first run 64.8 s | finishes; peak 1,514–1,560 MiB |
| Single-machine alternative, full history, 2 CPU / 2 GB | 1 first + 3 repeats | 46.3 s | 46.4 s (= worst) | 46.4 s; first run 52.8 s | finishes; peak 1,201–1,303 MiB |
| Single-machine alternative, 2× history, 2 CPU / 2 GB | 1 | killed | killed | killed at 54.4 s, exit 137, peak 2,108 MiB | no |
| DuckDB version 1 (whole-history repeat check), full history, 2 CPU / 2 GB | 1 first + 3 repeats | 227.5 s | 351.5 s (= worst, 3 runs) | 351.5 s; first run 438.1 s | answer only (no curated tables); equal to Spark on 74 of 74; process peak 1,625–1,654 MiB |
| DuckDB version 1, 3× history, 2 CPU / 2 GB | 1 first | failed | failed | stopped at 121.5 s, exit 1: DuckDB out of memory (1.3 of 1.3 GiB) removing repeat events; process peak 1,652 MiB, 0 kernel kills | **no:** does not finish as written |
| **DuckDB version 2 (repeat check month by month), full history, 2 CPU / 2 GB** | 1 first + 3 repeats | **221.6 s** | 232.2 s (= worst, 3 runs) | 232.2 s; first run 208.4 s | answer only; equal to Spark on 74 of 74; process peak 1,625–1,644 MiB |
| **DuckDB version 2, 3× history, 2 CPU / 2 GB** | 1 first | **648.6 s** | n/a (1 run) | 648.6 s | answer only; equal to Spark's 3× table on 74 of 74; process peak 1,765 MiB, 0 kills |
| Spark full rebuild, history, 4 CPU / 6 GB, untuned | 1 | 2,044.6 s | n/a (1 run) | 2,044.6 s | **no:** 1,200 s target, 1.7× over |
| Spark one month (2026-03, with corrections), history, 4 CPU / 6 GB, untuned | 1 | 326 s | n/a | 326 s | **no:** 180 s target |
| Spark one month (2025-11), history, 4 CPU / 6 GB, untuned | 1 | 292 s | n/a | 292 s | **no** |
| Spark full rebuild, 3× history, 4 CPU / 6 GB, untuned | 1 | 5,796 s | n/a (1 run) | 5,796 s | **no:** 4.8× the 1,200 s target |

### Where and why the analyst's Pandas script fails (2 CPU / 2 GB)

| Scale | Events | Runs | Finished | Time | Peak memory |
|---|---|---|---|---|---|
| 0.02 (dev) | 2,165,073 | 4 | 4 | median 41.7 s | 1,514–1,560 MiB |
| 0.03 | not recorded here | 4 | 1 | 50.8 s (the one that finished); 47.8–49.6 s when killed | 2,108 MiB when killed |
| 0.04 | not recorded here | 3 | 0 | killed at 41.6–45.3 s | the 2,048 MiB limit |
| 1.0 (history) | 107,923,388 | 3 | 0 | killed at 29.0–37.0 s | the 2,048 MiB limit |

- **Largest scale it survives:** 0.02, reliably. 0.03 is the breaking point (1 of 4 finished) `[high]`.
- **Where it dies:** on the full history, while it is still reading the clickstream files. Its log never reaches the order lines (`evidence/phase2_analyst_history_r1.log`) `[high]`.
- **Why:** it reads every clickstream file whole, with every column, into one in-memory table before it filters anything to the promotion windows. Memory grows with the whole history, not with the part the report needs.
  - At 0.02 it peaks at 1,560 MiB for 2,165,073 events, about 755 bytes per event (1,560 × 1,048,576 / 2,165,073).
  - At that rate the full 107.9 million events would need about 81 GB `[guess: assumes memory grows in a straight line; the run is killed long before, at 2 GiB]`.
- The full history is about 50 times what the script survives (107,923,388 / 2,165,073 ≈ 49.8).

### The single-machine alternative (2 CPU / 2 GB)

`work/jobs/baseline_alternative.py` is Pandas rewritten:
- it reads only the columns it needs, in batches;
- it keeps only the events inside a promotion window;
- nothing new is installed.

It gives the analyst's output exactly: 74 of 74 promotions match at 0.02 and 0.03 (`evidence/phase2_compare_dev.txt`, `phase2_compare_scale_0.03.txt`).
- On the full history it reads 107,923,388 events and 5,310,290 order lines, keeps 8,358,577 and 383,032, and finishes in a median of 46.3 s with a peak of 1,303 MiB at most.
- At 2× (scale 2.0, the generator's maximum) it is killed after 54.4 s, at 2,108 MiB. It had kept 16,722,022 of 216,001,964 events and died joining categories onto them.
- So its limit on 2 GiB lies between 1× and 2× `[high]`. 3× is beyond it on this machine, unless it is changed again.

**Scope, and why this is not yet a like-for-like comparison with Spark** `[high]`:
- The alternative reproduces the analyst's **report**, with the analyst's logic. It does not remove the February repeats (F-05) or the second November export (F-01), does not move app order times (F-02), and does not apply Finance's corrections (F-03). It also writes no curated tables and reconciles nothing.
- The Spark build does all of that for 107.9 million events and writes the curated history. Its promotion step alone, which reads the curated tables, takes 34.8 s.
- So "46 s against 34 min" compares two different jobs. The like-for-like question, the corrected report on one machine, is answered by DuckDB in the next section.

### The like-for-like single-machine competitor: DuckDB (2 CPU / 2 GB)

`work/jobs/baseline_duckdb.py` goes from the raw exports to the same table as `lake.kk.promo_performance`, under the same rules as the Spark pipeline (F-01, F-02, F-03, F-05, the windows and the medians), in one DuckDB 2.0.1 process with 2 threads and a 1,500 MB memory limit. DuckDB writes to disk when a step needs more. It is installed from `work/requirements-alt.txt`.

**It gives the same answer** `[high]`: 74 of 74 promotions equal Spark's table in all 34 columns, on dev and on the full history (`evidence/phase4_duckdb_laptop_history_equals_spark.txt`, and again after the last repeat, `..._r4_equals_spark.txt`). It took eight dev runs to get there; each fix is in PHASES.md (4d).

| Step | First run (s) | Repeats (s) | Median of repeats (s) | Spark untuned, 4 CPU / 6 GB (s) |
|---|---|---|---|---|
| events: read, map, drop repeats, daily counts | 155.3 | 131.8, 76.2, 75.1 | 76.2 | 1,413.6 (also writes the curated table) |
| order lines: newest export, order times | 64.5 | 63.7, 33.9, 34.1 | 34.1 | 106.8 (also writes) |
| corrections | 1.1 | 0.8, 0.3, 0.4 | 0.4 | 65.6 (MERGE into the table) |
| windows and lift | 212.4 | 151.7, 105.4, 115.8 | 115.8 | 34.8 (reads the curated tables) |
| **whole run, wall** | **438.1** | **351.5, 221.3, 227.5** | **227.5** | 2,044.6 (whole rebuild) |

Source: `evidence/phase4_duckdb_history_r{1..4}.log`, `evidence/measurements.csv`. Spark column: run 20261216T043530Z-523e3555 (`evidence/phase3_full_rebuild_history_run1.log`).

What this shows:
- **One 2-CPU, 2 GB machine produces the corrected answer at today's volume in under 4 minutes** (median of 3 repeats, 227.5 s; worst 351.5 s) `[high]`.
- **The comparison is fair on the answer, not on the work** `[high]`. Spark also writes the curated history, the rejects table and a full reconciliation; DuckDB keeps nothing. Spark's steps up to the same table (events, order lines, corrections, lift) took 1,620.8 s untuned, about 7× the DuckDB median, on twice the CPUs and three times the memory.
- **Memory is at the edge** `[high]`: the process peaked at 1,625–1,654 MiB, and the container reached its 2,048 MiB limit in every run (that figure includes file cache), with no kill. At 3× it may be killed `[guess]`; the 3× runs will show it.
- **Version 1 failed at 3×** (Results table): its repeat check over all 322.5M events at once ran out of DuckDB's 1.3 GiB after 121.5 s. That run is kept.

**Version 2 (decision 4.d2, PHASES.md):** the repeat check runs one month at a time. Events are written once to a work folder split by month; each month is de-duplicated alone. A repeat is an identical row, so it lands in the same month, and the result is unchanged. Memory now depends on the largest month, not the history (`work/jobs/duckdb_events.py`).

| Step | 1× first run (s) | 1× repeats (s) | 1× median of repeats (s) | 3× first run (s) | Spark 3× untuned, 4 CPU / 6 GB (s) |
|---|---|---|---|---|---|
| events | 137.7 | 144.5, 145.7, 140.6 | 144.5 | 414.6 | 4,258.4 (also writes) |
| order lines | 32.9 | 39.8, 35.3, 32.9 | 35.3 | 125.2 | 281.0 (also writes) |
| corrections | 0.4 | 0.4, 0.5, 0.8 | 0.5 | 2.4 | 186.9 |
| windows and lift | 35.9 | 45.7, 38.0, 42.1 | 42.1 | 104.1 | 84.9 |
| **whole run, wall** | **208.4** | **232.2, 221.6, 218.2** | **221.6** | **648.6** | 5,796 (whole rebuild) |

Source: `evidence/phase4_duckdb_history_r{5..8}.log`, `evidence/phase4_duckdb_scale_3.0x_r2.log`, `evidence/measurements.csv`; equality `evidence/phase4_duckdb_v2_laptop_{history,scale_3.0x}_equals_spark.txt`. 0 Kernel-Power events 11:40–12:06 UTC.

What version 2 shows:
- **One 2-CPU, 2 GB machine gives the corrected answer at triple volume in 10.8 minutes** `[high]`, one run so far. It equals Spark's 3× table on all 74 promotions.
- **It scales about linearly**: 648.6 s at 3× against 221.6 s at 1× (2.93×) `[high]`.
- **Spark's steps up to the same table took 4,811.2 s at 3×**, untuned: about 7.4× the DuckDB run, on twice the CPUs and three times the memory. Spark also writes the curated history and reconciles every row; DuckDB keeps nothing `[high]`.
- **Memory stays under the limit**: the process peaked at 1,765 MiB of 2,048 at 3× `[high]`. The margin is about 280 MiB; at much more than 3× it could fail again `[guess]`.
- **The month-by-month check also made the windows step faster** (212.4 → 35.9 s on a first run), because the windows now read already de-duplicated files.

- **The version 1 repeats vary** (221.3–351.5 s). The container used about 185% CPU in every run, so it was not starved of CPU. Runs 1–2 did more work at the same rate: likely reading the data cold from disk before Docker's file cache held it `[guess]`; one more repeat would show whether 220–230 s is the warm norm.

### The Spark build, untuned (4 CPU / 6 GB)

Full rebuild, run 20261216T043530Z-523e3555, 2,044.6 s wall (`evidence/phase3_full_rebuild_history_run1.log`):

| Step | Seconds | Share |
|---|---|---|
| schema gate | 4.9 | 0.2% |
| reference | 11.6 | 0.6% |
| events | 1,413.6 | 69.1% |
| order lines | 106.8 | 5.2% |
| corrections | 65.6 | 3.2% |
| reconcile | 397.2 | 19.4% |
| promotion lift | 34.8 | 1.7% |
| sum of steps (the other 10.1 s: process start and stop) | 2,034.5 | 99.5% |

The events step alone (23 min 34 s) is longer than the whole 20-minute budget.

One month, history (`evidence/phase3_step6_month_history_<M>_run.log`):

| Month | Wall | Events | Order lines | Corrections | Reconcile | Lift |
|---|---|---|---|---|---|---|
| 2026-03 | 326 s | 105.5 | 36.1 | 65.6 | 68.7 | 35.3 |
| 2025-11 | 292 s | 113.1 | 40.0 | 12.9 | 71.0 | 39.1 |

Correctness is unaffected by the speed. The rebuild balances in all 55 reconciliation units, and a month equals the full rebuild in 8 of 8 tests (`reports/reconcile_report.html`, `work/tests/check_month_equals_rebuild.py`).

### The Spark build at 3× (4 CPU / 6 GB, untuned)

Run 20261216T082951Z-108ccf3a on `scale_3.0x`: the history three times over, built by `work/jobs/tools/replicate_history.py` (same days, shifted IDs; checked by `work/tests/check_scale_copy.py`). Exit 0, no standby inside the run.

| Step | 1× seconds | 3× seconds | 3× / 1× |
|---|---|---|---|
| events | 1,413.6 | 4,258.4 | 3.01 |
| order lines | 106.8 | 281.0 | 2.63 |
| corrections | 65.6 | 186.9 | 2.85 |
| reconcile | 397.2 | 934.2 | 2.35 |
| promotion lift | 34.8 | 84.9 | 2.44 |
| **wall** | **2,044.6** | **5,796** | **2.83** |

- **Time grows about in line with the data, not faster** `[high]`: 2.83× the time for 3× the rows. Fixed costs (start-up, file listing, commits) are spread over more rows.
- **But the events step reached its memory limit** `[high]`. The de-duplication sort spilled 28,983 MB to disk, where it spilled nothing at 1× (`evidence/phase4_why_slow_rebuild_3x_108ccf3a_stages.txt`). It still scaled at 3.01×, so the disk absorbed it, but it is the first step to break at higher volume `[med]`.
- **The result is right at 3×** `[high]`: every count is exactly 3× the 1× build, and all 74 promotions have the same five lift percentages (`evidence/phase4_3x_lift_equals_1x.txt`).

### Why the Spark build is slow: event-log evidence (4 CPU / 6 GB, untuned)

From `evidence/phase4_why_slow_rebuild_523e3555_stages.txt`. Stage times can overlap, so they are not summed across stages.

| Stage | Step | Wall s | Tasks | Task s, median / longest | Shuffle | Spill to disk | What it does |
|---|---|---|---|---|---|---|---|
| 27 | events | 56.8 | 9,199 | 0.0 / 0.3 | none | 0 | lists the 9,199 raw files one by one |
| 28 | events | 174.5 | 303 | 0.5 / 37.2 | writes 10.7 GB | 0 | reads 107.9M rows and shuffles every column for the duplicate check |
| 30 | events | 758.8 | 200 | 14.4 / 21.0 | reads 10.7 GB | 0 | sorts by `event_id`, ranks copies, fills the cache (GC 143 s) |
| 34 | events | 131.7 | 200 | 2.4 / 4.6 | writes 10.0 GB | 0 | reads the 6.5 GB cache and shuffles all rows again, by month, for the write |
| 37 | events | 235.6 | 30 | 32.9 / 43.6 | reads 10.0 GB | 0 | writes 2.3 GB of Iceberg files |
| 237 | reconcile | 48.5 | 9,199 | 0.0 / 0.2 | none | 0 | lists the same 9,199 files again |
| 253 | reconcile | 80.4 | 35 | 5.8 / 24.7 | writes 0.9 GB | 205 MB | anti join of raw row ids |
| 257 | reconcile | 108.1 | 29 | 14.4 / 17.4 | reads 1.7 GB | 613 MB | anti join of raw row ids |

What the evidence shows:
- **The duplicate check is the largest single cost** `[high]`. Stages 28 and 30 take 934 s, 46% of the rebuild. They move every column of every event (10.7 GB) to find 429,495 repeats, which is 0.4% of the rows.
- **All events are shuffled a second time for the write** `[high]`: 10.0 GB, with stages 34 and 37 taking 368 s.
- **The machine is busy computing, not waiting** `[high]`. The events step used 5,328 executor-seconds in 1,413.6 s, so 3.8 of 4 cores were busy on average. More memory would not help much here; less data moved would.
- **The reconciliation** reads the raw rows about 6 times (stages 238, 241, 247, 254, 262, 268), and its two anti joins spill 818 MB to disk `[high]`.
- **Uneven tasks (skew)** `[high]`:
  - In stage 28 the longest read task takes 37.2 s, against a median of 0.5 s.
  - In stage 253 the longest join task takes 24.7 s, against a median of 5.8 s.
  - The sort in stage 30 is even: 14.4 s median, 21.0 s longest.
  - The causes are the subject of ADR-006.

**One month, 2026-03** (`evidence/phase4_why_slow_month_history_2026-03_stages.txt`) `[high]`:
- The month's reconciliation reads the whole events table, 107.5 million rows, not one month. It filters on `date_format(event_ts)`, which Iceberg cannot use to skip partitions (`work/jobs/steps/reconcile_month.py:42`).
- The month's events are written by a single task (stage 12: 19.7 s, 1 task), so 3 of the 4 cores wait.
- The corrections check compares the whole order-lines table by time travel (727 MB shuffled), although only one month changed.
- The lift tables are rebuilt from all 107.5 million events (35.3 s).

## Before / after

The fixes are tested one at a time, in the order recorded in `PHASES.md` (Phase 4, one-day plan 4.d1-4.d6): (1) the month reconcile selects events by an `event_ts` range; (2a) the duplicate check ranks only repeated-id candidates; (3) reading folders instead of 9,199 paths; (3b) file numbering without a single-task window; (4) the write distribution. Fixes 2b, 5, 6 and 7 are held in reserve. A fix that does not help keeps its row.

All rows: Spark 4.1.2 local mode, 4 CPU / 6 GB, sleep off.

| Fix | Query or stage | Before | After | Change |
|---|---|---|---|---|
| 1 | Month reconcile, scan of curated events (stage 245, pair 3) | 107.5M rows read, 34 tasks, 26.4 s | 5.0M rows read, 2 tasks, 6.8 s | −95% rows |
| 1 | Month reconcile step, executor run time (pair 3) | 336 s | 175 s | −48% |
| 1 | Month reconcile step, wall (3 back-to-back pairs) | 122.7, 103.4, 101.9 s (median 103.4) | 91.0, 77.9, 66.5 s (median 77.9) | −31.7 s median per pair (−25.5 to −35.4); new faster in 3 of 3 |
| 1 | Whole month run 2026-03, host wall (3 pairs) | 629, 537, 466 s (median 537) | 533, 502, 461 s (median 502) | new faster in 3 of 3, by 5 to 96 s; within the run-to-run spread of 163 s |

**Fix 1, hypothesis:** the month reconcile read all 107.5M curated events because it selected the month with `date_format(event_ts)`, which Iceberg cannot use to skip files; selecting by an `event_ts` range reads only month M. **Held.** The scan now carries the range (`evidence/phase4_fix1_test_before.txt` FAIL, `..._after.txt` PASS, same rows in 5 of 5 months on dev) and reads 5.0M rows instead of 107.5M. The dev month still equals the full rebuild (`evidence/phase4_fix1_month_dev_2026-03_check.log`). Every run reconciled (row ids 0/0/0).
- Method: `work/jobs/run_ab_months.sh fix1 f8aeaf8 2026-03 3`, old code (`f8aeaf8`) against new (`6b5df5b`), order alternating per pair; logs `evidence/phase4_fix1_ab_2026-03_{old,new}_p{1,2,3}.log`; stages `evidence/phase4_fix1_ab_stages_p3_{old,new}.txt` (`work/jobs/tools/eventlog_stages.py`).
- Conditions: the laptop was slower than in the morning: the same month took 292-326 s at 05:21 and 461-629 s in this series. Both sides ran in the same sitting, alternating, so the comparison holds; these whole-run times are not target figures. In pair 3, the steps fix 1 does not touch differed between old and new by +1% to +13% in executor time (events 456 / 461 s, corrections 323 / 364 s), under the 20% conditions limit (INC-002).
- Not the month target: the month run is still 461-533 s here, because the events, corrections and order-line steps still do work across the whole history. Fixes 2a, 3 and 4 address the shared cost.

**Fix 2a (dev before/after, 4.d1):** full dev rebuild, old `c5db4db` then new `e98ef48`, back to back (`run_ab_months.sh fix2a_dev c5db4db full 1 dev`; logs `evidence/phase4_fix2a_dev_ab_full_{old,new}_p1.log`; stages `evidence/phase4_fix2a_dev_stages_{old,new}.txt`).

| Fix | Query or stage | Before | After | Change |
|---|---|---|---|---|
| 2a | Duplicate check shuffle (dev; old stage 28 vs new stages 28 + 32) | 231 MB, all rows and columns | 28 MB of id hashes + 2 MB of candidate rows | −87% |
| 2a | Events step shuffle write (dev) | 430 MB | 207 MB | −52%; the rest is the write's shuffle (fix 4) |
| 2a | Events step executor run time (dev) | 388 s | 325 s | −16% |
| 2a | Events step wall (dev) | 202.6 s | 152.2 s | −25% |
| 2a | Whole dev rebuild, host wall | 423 s | 329 s | −22% (one pair; supporting only) |
| 2a | Spill (dev, every step) | 0 | 0 | none either side at dev size |

**Fix 2a, hypothesis:** sorting every event to find 0.4% repeats is the largest cost of the rebuild; ranking only ids whose hash repeats removes most of that shuffle without changing any outcome. **Held on dev.** The duplicate check's shuffle fell from 231 MB to 30 MB. Every raw event has the same outcome as the rank-everything rule (2,165,073 rows, 0 differ; `evidence/phase4_fix2a_check_classify_equals_reference_{before,after}.txt`), the crafted cases pass under forced hash collisions (`..._check_classify_events_{before,after}.txt`), the rebuild reconciles (row ids 0/0/0), and month 2026-02, where all the duplicates are, equals the full rebuild including its 8,242 rejected repeats (compare PASS, same fingerprint). Cost seen: the raw files are now read twice (the hash count, then the classification; stage walls 24.7 s + 17.9 s against 37.8 s for the one old read). At dev size there is no spill either side, so the 3× spill (28,983 MB) can only be checked on the history, in the final series.

**Fix 3b, measured before it is built:** the single-task window stages that log "No Partition Defined" took 3.1 s in total (9 stages, longest 2.76 s) of a 451 s month run, so 3b can save at most 0.7% of a month run. It removes a misleading warning; it is not a speed fix (`evidence/phase4_fix3b_window_stages_month_2026-03.txt`).

**Fixes 3 and 3b (dev before/after, 4.d1):** full dev rebuild, old `475e154` (fix 2a) then new `50c7816` (fixes 3 and 3b), back to back (`run_ab_months.sh fix3_dev 475e154 full 1 dev`; logs `evidence/phase4_fix3_dev_ab_full_{old,new}_p1.log`; stages `evidence/phase4_fix3_dev_stages_{old,new}.txt`). Both fixes are in one commit range, so one pair measures them together; the stages show which part each removed.

| Fix | Query or stage | Before | After | Change |
|---|---|---|---|---|
| 3 | File-listing job in the events step (dev; old stage 27, 9,188 tasks) | 49.0 s | none | removed |
| 3 | File-listing job in the reconcile step (dev; old stage 203, 9,188 tasks) | 40.9 s | none | removed |
| 3 + 3b | Events step wall (dev) | 163.9 s | 109.0 s | −54.9 s (−33%) |
| 3 + 3b | Reconcile step wall (dev) | 83.8 s | 49.0 s | −34.8 s (−42%) |
| 3b | Reconcile step: raw-file reads (292-task stages) | 4 | 3 | the cached file list adds no read |
| 3b | "No Partition Defined" warnings, whole run | 62 | 0 | removed |
| 3 + 3b | Whole dev rebuild, host wall | 316 s | 226 s | −90 s (−28%; one pair; supporting only) |
| 3 + 3b | Spill (dev, every step) | 0 | 0 | none either side at dev size |

**Fix 3, hypothesis:** with 9,198 raw files, above Spark's default of 32 paths, every raw read starts a distributed listing job of one task per file, and that overhead is paid in the events step and again in reconcile. Listing on the driver removes it. **Held on dev.** Both 9,188-task stages are gone (89.9 s of stage wall), which accounts for the 90 s saved. The test went from FAIL to PASS with the same rows and hash (`evidence/phase4_fix3_test_{before,after}.txt`).

**Fix 3b, result:** as bounded above, it is not a speed fix. The single-partition window stages are replaced by hash numbering with a collision check (`evidence/phase4_fix3b_test_{before,after}.txt`). The warnings are gone, and the reconcile step reads the raw files once fewer, not once more.

- Conditions: the steps the fixes do not touch matched: order lines 50 / 50 s executor time, corrections 18 / 17 s. Promo performance was 17 / 13 s, a 4 s difference on a small step.
- Correctness: both runs balance in every source and month, with 0 missing, 0 written twice and 0 without a raw ancestor. Month 2026-02 reprocessed alone equals the new rebuild in all 24 months (compare PASS, `evidence/phase4_fix3_dev_month_2026-02_compare.txt`).

**Fix 4 (dev before/after, 4.d1): measured, not kept.** Full dev rebuild, old `50c7816` (fixes 1-3b) then new `999c882`, back to back (`run_ab_months.sh fix4_dev 50c7816 full 1 dev`; logs `evidence/phase4_fix4_dev_ab_full_{old,new}_p1.log`; stages `evidence/phase4_fix4_dev_stages_{old,new}.txt`). The new code wrote events with the Iceberg write option `distribution-mode=none`, so there was no shuffle by month, then compacted each month back to one file (`rewrite_data_files`). The test went from FAIL to PASS on a throwaway table (`evidence/phase4_fix4_test_{before,after}.txt`). The code was reverted after this run.

| Fix | Query or stage | Before | After | Change |
|---|---|---|---|---|
| 4 | Events write: shuffle by month + write (old stages 37 + 40) vs write without shuffle (new stage 37) | 6.3 + 6.1 = 12.4 s, 176 MB shuffled | 24.3 s, 0 MB shuffled, 1,385 small files | write alone is slower |
| 4 | Compaction back to one file per month (new stages 38-58, 21 one-task jobs) | none | 1,385 files -> 21; 73.1 s of stage time, about 16 s elapsed (17:10:51 to 17:11:07) | added cost |
| 4 | Events step wall (dev) | 111.3 s | 138.6 s | +27.3 s (+25%) |
| 4 | Events step executor run time (dev) | 354 s | 446 s | +26% |
| 4 | Whole dev rebuild, host wall | 225 s | 255 s | +30 s (one pair; supporting only) |

**Fix 4, hypothesis:** the shuffle by month before the events write is the largest cost left, so writing without it and compacting afterwards is cheaper. **Rejected on dev.** The shuffle was small (176 MB), and writing 1,385 small files without it took longer than shuffling and writing 24 files. The compaction then re-read and re-wrote every event. Decision rule agreed before the run: keep only if write plus compaction is faster. It was not, so the hash write stays (ADR-004 layout unchanged: one file per month).
- Conditions: the untouched steps matched: order lines 50 / 46 s executor time, reconcile 128 / 129 s.
- Correctness was not the issue: both runs balance in every source and month. Month 2026-02 equals the new rebuild, with 1 file per month (compare PASS, `evidence/phase4_fix4_dev_month_2026-02_compare.txt`).
- Not tested: the history, where the shuffle was 10.0 GB in run 1 (stage 34). The trade could differ there `[guess]`; the compaction would also have to re-read all 107.5M events. It is not re-run, for lack of time; the final series measures the kept code.

### Layout experiments (ADR-004)

**Question:** does the chosen layout of `events` (partitioned by month, zstd, about one file per month after compaction) make the readers' queries cheap, against one-change alternatives? `events` is the only table large enough to matter (2,333.1 MB of 2,471.6 MB across the three large tables, `evidence/phase3_layout_state_history.txt`).

**Method:**
- `work/jobs/layout_variants.py` copies the curated `events` table at one snapshot into the experiment namespace `kk_layout`. Each copy changes one thing:
  - `day`: partitioned by day instead of month (ADR-004 alternative A).
  - `snappy`: snappy compression instead of zstd (alternative D).
  - `small`: a file-size target of the base median / 12, the state of a table that is never compacted.
- Every copy is checked to hold the same rows (row count and content hash) as the base, or the script fails.
- `work/jobs/layout_queries.py` runs four queries on the base and each copy:
  - q1: last 90 days by day, category and event type (Adwoa after the mid-lab change).
  - q2: one promotion's own window plus its comparison windows (Adwoa today).
  - q3: one month (the month reprocess; Module 5B reading a month).
  - q4: the full history by month, with a value column (5B reading everything).
- Each query runs once cold and 3 times warm, with the order of the layouts rotated per run, on 4 CPU / 6 GB.
- Per run it records:
  - wall time around `collect()`;
  - the Iceberg scan metrics: data files read, and the total size of those files;
  - the input bytes of the run's stages, which count only the columns read.
- All four layouts must return identical answers to every query, or the script fails.
- Dev check run, used to prove the scripts work, not for figures: `evidence/phase4_layout_queries_dev.log`, PASS.

**Results, full history (107,493,310 events; 2026-12-16 19:25-19:31 UTC; 4 CPU / 6 GB; warm median of 3 runs after 1 cold run).** Base = the curated table at snapshot 3111447944107726912: 33 files, not one per month, because maintenance has not run since its last write. Every layout returned the same answers to every query (PASS). Sources: `evidence/phase4_layout_variants_history.{log,json}`, `evidence/phase4_layout_queries_history.{log,json}`.

| Layout | Files in table | Size on disk | q1 last 90 days by day and category | q2 one promotion, 9 windows | q3 one month | q4 full history by month |
|---|---|---|---|---|---|---|
| base: month, zstd | 33 | 2,227.3 MB | 2.55 s; 7 files, 340.6 MB | 0.44 s; 6 files, 340.6 MB | 0.56 s; 1 file, 102.5 MB | 14.22 s; 33 files |
| day: day, zstd | 730 | 1,931.2 MB | 2.60 s; 91 files, 294.7 MB | 0.23 s; 9 files, 25.9 MB | 0.40 s; 31 files, 90.6 MB | 16.27 s (max 26.09 s); 730 files |
| snappy: month, snappy | 32 | 3,155.2 MB | 2.54 s; 7 files, 483.3 MB | 0.44 s; 6 files, 483.2 MB | 0.61 s; 1 file, 145.5 MB | 14.52 s; 32 files |
| small: month, zstd, ~6.4 MB target | 626 | 2,306.1 MB | 2.57 s; 97 files, 356.5 MB | 0.61 s; 95 files, 356.4 MB | 0.35 s; 28 files, 107.6 MB | 15.06 s; 626 files |

"Files" and "MB" per query are Iceberg's scan metrics: the data files the query had to open and their total size, after partition pruning. q1 covers 2026-07-03 to 2026-10-01 (end exclusive); q2 is promotion FS2609C, its own window plus 8 comparison windows; q3 is 2026-03.

**What this shows:**
- **Adwoa's 90-day question does not get faster by day.** 2.55 s by month against 2.60 s by day. The 90 days span 3-4 monthly files either way, and the query time is not spent opening files.
- **Day partitions help only narrow windows:** a promotion's 9 two-hour windows scan 25.9 MB instead of 340.6 MB (13 times less), but that saves 0.21 s.
- **Day partitions hurt the full read:** 730 files make 5B's full read 2.05 s slower (16.27 against 14.22 s), and less steady (worst 26.09 s).
- **Snappy saves no time and costs 42% more disk** (3,155.2 against 2,227.3 MB). zstd stays.
- **Uncompacted small files** cost 0.84 s on the full read and 0.17 s on the promotion query. They make a one-month read 0.21 s faster, because 28 files spread over 4 cores while one file is read by one task. Compaction stays.
- **Decision for ADR-004:** months, zstd and compaction are confirmed. The mid-lab change (Phase 5) is made as partition evolution for new data, but rewriting the existing 90 days by day is not worth its cost: it would not speed up the 90-day query.
- **Not used:** the stage input bytes. Iceberg reads report almost none (54,550 bytes for q1 on base), so that column is not a measure of data read here. The scan metrics above are.

### Mid-lab change: maintenance with two partition specs (known limit, not fixed)

**What happened (full history, 2026-12-16, 4 CPU / 6 GB):**
- After the change, `events` held two specs: 32 files by month (23 months) and 28 files by day (2026-02, reprocessed after the change).
- Maintenance compacts each spec into itself, so no old month is moved to days (check M1 PASS, `evidence/phase5_history_run.log`).
- But the month-spec call rewrote all 32 old files (2,239,309,382 bytes) into 27, months that already had one file included.
- It took 613.8 s, against 213.3 s for the same table in Phase 3, which rewrote 16 files into 7 and left single-file months alone (`evidence/phase3_step7_maintenance_history.json`).
- 4 months ended with 2 files instead of 1 (`evidence/phase5_history_events_files_after_maintenance.txt`).
- Content is unchanged: every month's row count and hash, and the 90-day answer, match the capture taken before the change (check M2 PASS).

**Cause:** not found `[guess]`: the call passes a `where` over the spec's time ranges and `output-spec-id`; one of them seems to make every file a candidate. Confirming it would take a dev test with single-file months under two specs.

**Why it is not fixed (student decision, 2026-12-16):**
- Correctness is not affected, only maintenance time and rewritten bytes.
- Under decision 5.5 the final timed rebuilds write every month by day, so the submitted table has one spec. Its maintenance takes the single-spec path, which is the Phase 3 behaviour.
- Cost if it matters later: about 400 s more per maintenance run while a table holds two specs, and 2.2 GB rewritten each time.

## Caveats

- **The Spark figures are single runs.** The measurement rule is one first run and at least 3 repeats. The rebuild and the months are repeated in Phase 4 before any before/after claim. The same events step took 37 min 18 s in an earlier run (step 2, 2026-12-15) and 23 min 34 s here. The cause is not known `[guess: operating-system file cache, or other load on the laptop]`.
- **Spark UI evidence comes from the event logs,** parsed into text, not from screenshots. The history server (`docker compose --profile history up -d spark-history`) replays the same logs, if a reviewer wants the pages.
- **The parser** is `work/jobs/tools/eventlog_stages.py`. It was moved out of a scratch folder and split into functions; its output is identical to the version that produced the evidence files (`evidence/phase4_eventlog_parser_refactor_equivalence.txt`). It runs inside the Spark container, because the event logs live in the lake volume.
- **3× is replicated, not generated.** The generator stops at 2.0. The 3× copy repeats the history three times with shifted IDs: same days, same products, same customers. Real growth would add new customers and products; that does not change the volume per day, which is what the timings depend on `[med]`.
- **The history-server container** used about 42% of one CPU during the 3× run. Docker has 8 CPUs and Spark is pinned to 4, so it should not have slowed the run `[med]`.
- **Spill figures:** the "spill to disk" column is bytes actually written to disk. Spark also reports the in-memory size of the spilled data, which is larger (11.3 GB across the reconcile step).
- **The Pandas comparison is not like for like** (see the single-machine alternative section). It answers "can one machine run the analyst's report", not "can one machine build the curated history".
