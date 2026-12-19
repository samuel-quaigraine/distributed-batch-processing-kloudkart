# Runtime report

**Status:** 2026-12-17. Covers the single-machine baseline (Phase 2), the untuned Spark build (Phase 3) with the reasons it is slow, the tuning fixes (Phase 4), the first final timed series, and the redesign of the events step that followed it (STEPs 0–4) with its own final series. **Both time targets are still missed** on the final redesign series (section "Redesign of the events step, and the final redesign series"): the full rebuild by 17 s at the median (1,217 s against 1,200 s), one month by 98 s (278 s against 180 s). The misses are recorded with their causes; the month speed-up (STEP 5) was not built (student, 2026-12-17). **Updated 2026-12-18, series final3 with 64 shuffle partitions, the submitted code:** rebuild median 1,240.5 s of 4 runs (missed by 40.5 s; one run of four under 1,200 s), month median 259 s of 4 runs (missed by 79 s); section "Series final3".

## Target

| Target | Source | Status before tuning | First final series, tuned (4 CPU / 6 GB) | Final redesign series (4 CPU / 6 GB) |
|---|---|---|---|---|
| Full rebuild of the curated history in **< 20 min** (1,200 s), with margin for 3× growth | the lab brief, line 26 | **missed:** 34 min 4.6 s (2,044.6 s) | **missed:** median 1,862.5 s (31 min 2.5 s) of 4 runs, 1.55× the target | **missed by 17 s:** median 1,217 s (20 min 17 s) of 3 runs, 1.01× the target; one run of three under it (1,145 s); no margin for 3×. **Series final3, 64 shuffle partitions (submitted code), 2026-12-18: missed by 40.5 s,** median 1,240.5 s of 4 runs; run 1 at 1,198 s under it |
| One month reprocessed alone in **< 3 min** (180 s), other months untouched, with margin for 3× | same line | **missed:** 292–326 s | **missed** on time: median 294 s of 4 runs, 1.6× the target; **met** on "other months untouched" (23 of 23 months' files unchanged) | **missed** on time: median 278 s (4 min 38 s) of 3 runs, 1.54× the target; **met** on "other months untouched". **Series final3, 64 partitions: missed,** median 259 s of 4 runs, 1.44× the target; other months untouched (PASS) |
| Where and why Adwoa's Pandas script fails: peak memory and the largest scale it survives | brief line 83; rubric criterion 1 | **done** | unchanged | unchanged |
| The same question answered by a single-machine alternative that was actually run | brief line 81; rubric criterion 5 | **done** at 1× and 2× (the analyst's logic); like-for-like (DuckDB, corrected) **done at 1× and 3×**: 221.6 s and 648.6 s on 2 CPU / 2 GB | unchanged; DuckDB 3× repeats added: median 818.3 s | unchanged |
| The pipeline at 3× today's volume | brief line 28 | **Spark measured:** 96 min 36 s untuned, correct (lift identical to 1×) | tuned 3× not run (time); projected about 5,300 s `[guess]` | not run (time); projected about 3,440 s `[guess]` (1,217 × the untuned ratio 2.83) |

## Method

- **Hardware:** Windows 11, 32 GB RAM; Docker Desktop on WSL 2 with 8 CPUs and 15.5 GiB for Docker (`evidence/phase0_limits.txt`).
- **Pinned limits, beside every figure below:**
  - Spark: 4 CPUs, 6 GiB, no swap, checked three ways (`docker inspect`, the cgroup, the JVM). The Spark driver has 4 GB of it, local mode, `defaultParallelism` 4.
  - Pandas "laptop": 2 CPUs, 2 GiB, no swap (`docker-compose.yml`); every killed run hit the 2,048 MiB limit.
- **Versions:** Spark 4.1.2, Iceberg 1.11.0, Python 3.13.14, image `pyspark-notebook:2026-07-13`.
- **Pandas and the alternative:** `work/jobs/measure_laptop_run.sh <engine> <dataset> <scale> <first|repeat> <n>`. Timed from process start to process exit. Peak memory is the script's own resident peak (`ru_maxrss`, via `work/jobs/peak_rss_launcher.py`). The container's counter also counts file cache, so it is not used for peaks. One first run, then 3 repeats; the median and worst of the repeats are reported. The analyst script is unchanged (its sha256 is checked before and after every run).
- **Spark:** `time` on the host around `spark-submit work/jobs/build_history.py`, so wall time includes Spark start-up. Step times come from the job's own step logger (`work/logs/build_history.log`). Laptop sleep was off, and the Windows event log shows no standby inside any reported run.
- **Why it is slow:** the Spark event log of each run, parsed per stage by `work/jobs/tools/eventlog_stages.py` (step boundaries in `evidence/phase4_eventlog_steps_month_history_2026-03.txt`, `evidence/phase4_eventlog_steps_rebuild_3x_108ccf3a.txt`, `evidence/phase4_eventlog_steps_rebuild_523e3555.txt`, `evidence/phase4_eventlog_steps_rebuild_run2_247ffff0.txt`): stage time, tasks, the median and longest task, shuffle, spill, GC.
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
| **DuckDB version 2, 3× history, 2 CPU / 2 GB** | 1 first + 3 repeats | **818.3 s** | 958.5 s (= worst, 3 runs) | 958.5 s; first run 648.6 s | answer only; equal to Spark's 3× table on 74 of 74 (first run); process peak 1,765–1,791 MiB, 0 kills |
| Spark full rebuild, history, 4 CPU / 6 GB, untuned | 1 | 2,044.6 s | n/a (1 run) | 2,044.6 s | **no:** 1,200 s target, 1.7× over |
| Spark one month (2026-03, with corrections), history, 4 CPU / 6 GB, untuned | 1 | 326 s | n/a | 326 s | **no:** 180 s target |
| Spark one month (2025-11), history, 4 CPU / 6 GB, untuned | 1 | 292 s | n/a | 292 s | **no** |
| Spark full rebuild, 3× history, 4 CPU / 6 GB, untuned | 1 | 5,796 s | n/a (1 run) | 5,796 s | **no:** 4.8× the 1,200 s target |
| **Spark full rebuild, history, 4 CPU / 6 GB, tuned, events by day (final series)** | 1 first + 3 repeats | **1,862.5 s** (all 4); repeats 1,858 s | n/a (4 runs) | 1,871 s; first run 1,867 s | **no:** 1.55× the 1,200 s target |
| **Spark one month 2026-03, history, 4 CPU / 6 GB, tuned (final series)** | 1 first + 3 repeats | **294 s** (all 4); repeats 291 s | n/a (4 runs) | 309 s; first run 297 s | **no:** 1.6× the 180 s target; other months untouched |
| **Spark full rebuild, history, 4 CPU / 6 GB, after the redesign (final redesign series)** | 1 first + 2 repeats | **1,217 s** (all 3); repeats 1,145 and 1,240 s | n/a (3 runs) | 1,240 s; first run 1,217 s | **no, by 17 s:** 1.01× the 1,200 s target |
| **Spark one month 2026-03, history, 4 CPU / 6 GB, after the redesign (final redesign series)** | 1 first + 2 repeats | **278 s** (all 3); repeats 282 and 278 s | n/a (3 runs) | 282 s; first run 277 s | **no:** 1.54× the 180 s target; other months untouched |

### Where and why the analyst's Pandas script fails (2 CPU / 2 GB)

| Scale | Events | Runs | Finished | Time | Peak memory |
|---|---|---|---|---|---|
| 0.02 (dev) | 2,165,073 | 4 | 4 | median 41.7 s | 1,514–1,560 MiB |
| 0.03 | 3,223,678 generated (before injected repeats; `evidence/phase2_generate_scale_0.03.txt`) | 4 | 1 | 50.8 s (the one that finished); 47.8–49.6 s when killed | 2,108 MiB when killed |
| 0.04 | 4,301,410 generated (before injected repeats; `evidence/phase2_generate_scale_0.04.txt`) | 3 | 0 | killed at 41.6–45.3 s | the 2,048 MiB limit |
| 1.0 (history) | 107,923,388 | 3 | 0 | killed at 29.0–37.0 s | the 2,048 MiB limit |

The 0.02 count is raw rows read; the 0.03 and 0.04 counts are the generator's own count, which comes before the injected repeated events. By the generator's count, dev has 2,156,831 (`evidence/phase0_generate_dev.txt`), 0.4% fewer than its raw rows.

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
- At 2× (scale 2.0, the generator's maximum) it is killed after 54.4 s, at 2,108 MiB. This peak, like the 0.03 one, is above the 2,048 MiB container limit. It is the process's own `ru_maxrss`, which counts every resident page, including file-backed pages that the cgroup charges and reclaims differently `[guess]`. Reading `memory.stat` (anon against file) at the kill would confirm it. It had kept 16,722,022 of 216,001,964 events and died joining categories onto them.
- So its limit on 2 GiB lies between 1× and 2× `[high]`. 3× is beyond it on this machine, unless it is changed again.

**Scope, and why this is not yet a like-for-like comparison with Spark** `[high]`:
- The alternative reproduces the analyst's **report**, with the analyst's logic. It does not remove the February repeats (F-05) or the second November export (F-01), does not move app order times (F-02), and does not apply Finance's corrections (F-03). It also writes no curated tables and reconciles nothing.
- The Spark build does all of that for 107.9 million events and writes the curated history. Its promotion step alone, which reads the curated tables, takes 34.8 s.
- So "46 s against 34 min" compares two different jobs. The like-for-like question, the corrected report on one machine, is answered by DuckDB in the next section.

### The like-for-like single-machine competitor: DuckDB (2 CPU / 2 GB)

`work/jobs/baseline_duckdb.py` goes from the raw exports to the same table as `lake.kk.promo_performance`, under the same rules as the Spark pipeline (F-01, F-02, F-03, F-05, the windows and the medians), in one DuckDB 2.0.1 process with 2 threads and a 1,500 MB memory limit. DuckDB writes to disk when a step needs more. It is installed from `work/requirements-alt.txt`.

**It gives the same answer** `[high]`: 74 of 74 promotions equal Spark's table in all 34 columns, on dev and on the full history (`evidence/phase4_duckdb_laptop_history_equals_spark.txt`, and again after the last repeat, `evidence/phase4_duckdb_laptop_history_r4_equals_spark.txt`). It took eight dev runs to get there; each fix is in PHASES.md (4d).

| Step | First run (s) | Repeats (s) | Median of repeats (s) | Spark untuned, 4 CPU / 6 GB (s) |
|---|---|---|---|---|
| events: read, map, drop repeats, daily counts | 155.3 | 131.8, 76.2, 75.1 | 76.2 | 1,413.6 (also writes the curated table) |
| order lines: newest export, order times | 64.5 | 63.7, 33.9, 34.1 | 34.1 | 106.8 (also writes) |
| corrections | 1.1 | 0.8, 0.3, 0.4 | 0.4 | 65.6 (MERGE into the table) |
| windows and lift | 212.4 | 151.7, 105.4, 115.8 | 115.8 | 34.8 (reads the curated tables) |
| **whole run, wall** | **438.1** | **351.5, 221.3, 227.5** | **227.5** | 2,044.6 (whole rebuild) |

Source: `evidence/phase4_duckdb_history_r1.log`, `evidence/phase4_duckdb_history_r2.log`, `evidence/phase4_duckdb_history_r3.log`, `evidence/phase4_duckdb_history_r4.log`, `evidence/measurements.csv`. Spark column: run 20261216T043530Z-523e3555 (`evidence/phase3_full_rebuild_history_run1.log`).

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

Source: `evidence/phase4_duckdb_history_r5.log`, `evidence/phase4_duckdb_history_r6.log`, `evidence/phase4_duckdb_history_r7.log`, `evidence/phase4_duckdb_history_r8.log`, `evidence/phase4_duckdb_scale_3.0x_r2.log`, `evidence/measurements.csv`; equality `evidence/phase4_duckdb_v2_laptop_history_equals_spark.txt`, `evidence/phase4_duckdb_v2_laptop_scale_3.0x_equals_spark.txt`. 0 Kernel-Power events 11:40–12:06 UTC.

3× repeats (added 2026-12-17): 818.3, 736.7 and 958.5 s, median **818.3 s**, process peak 1,768–1,791 MiB, 0 kills (`evidence/phase4_duckdb_scale_3.0x_r3.log`, `evidence/phase4_duckdb_scale_3.0x_r4.log`, `evidence/phase4_duckdb_scale_3.0x_r5.log`, `evidence/measurements.csv` lines 37–39). 0 Kernel-Power events 12:00–13:10 UTC. The repeats were slower than the first run, by 88–310 s; the cause is not known. The series ran one job at a time, so no Spark job overlapped them `[high]` (`work/jobs/run_before_series.sh`).

What version 2 shows:
- **One 2-CPU, 2 GB machine gives the corrected answer at triple volume in 10.8–16.0 minutes** (median of the repeats 818.3 s, 13.6 min) `[high]`. It equals Spark's 3× table on all 74 promotions.
- **It scales a little worse than linearly**: the repeat medians are 818.3 s at 3× against 221.6 s at 1× (3.69×); the first runs were 648.6 s against 208.4 s (3.11×) `[high]`.
- **Spark's steps up to the same table took 4,811.2 s at 3×**, untuned: about 5.9× the DuckDB repeat median (7.4× its first run), on twice the CPUs and three times the memory. Spark also writes the curated history and reconciles every row; DuckDB keeps nothing `[high]`.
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

**Fix 1, hypothesis:** the month reconcile read all 107.5M curated events because it selected the month with `date_format(event_ts)`, which Iceberg cannot use to skip files; selecting by an `event_ts` range reads only month M. **Held.** The scan now carries the range (`evidence/phase4_fix1_test_before.txt` FAIL, `evidence/phase4_fix1_test_after.txt` PASS, same rows in 5 of 5 months on dev) and reads 5.0M rows instead of 107.5M. The dev month still equals the full rebuild (`evidence/phase4_fix1_month_dev_2026-03_check.log`). Every run reconciled (row ids 0/0/0).
- Method: `work/jobs/run_ab_months.sh fix1 57016ac 2026-03 3`, old code (`57016ac`) against new (`92076ad`), order alternating per pair; logs `evidence/phase4_fix1_ab_2026-03_old_p1.log`, `evidence/phase4_fix1_ab_2026-03_old_p2.log`, `evidence/phase4_fix1_ab_2026-03_old_p3.log`, `evidence/phase4_fix1_ab_2026-03_new_p1.log`, `evidence/phase4_fix1_ab_2026-03_new_p2.log`, `evidence/phase4_fix1_ab_2026-03_new_p3.log`; stages `evidence/phase4_fix1_ab_stages_p3_old.txt`, `evidence/phase4_fix1_ab_stages_p3_new.txt` (`work/jobs/tools/eventlog_stages.py`).
- Conditions: the laptop was slower than in the morning: the same month took 292-326 s at 05:21 and 461-629 s in this series. Both sides ran in the same sitting, alternating, so the comparison holds; these whole-run times are not target figures. In pair 3, the steps fix 1 does not touch differed between old and new by +1% to +13% in executor time (events 456 / 461 s, corrections 323 / 364 s), under the 20% conditions limit (INC-002).
- Not the month target: the month run is still 461-533 s here, because the events, corrections and order-line steps still do work across the whole history. Fixes 2a, 3 and 4 address the shared cost.

**Fix 2a (dev before/after, 4.d1):** full dev rebuild, old `6ee5130` then new `4b19065`, back to back (`run_ab_months.sh fix2a_dev 6ee5130 full 1 dev`; logs `evidence/phase4_fix2a_dev_ab_full_old_p1.log`, `evidence/phase4_fix2a_dev_ab_full_new_p1.log`; stages `evidence/phase4_fix2a_dev_stages_old.txt`, `evidence/phase4_fix2a_dev_stages_new.txt`).

| Fix | Query or stage | Before | After | Change |
|---|---|---|---|---|
| 2a | Duplicate check shuffle (dev; old stage 28 vs new stages 28 + 32) | 231 MB, all rows and columns | 28 MB of id hashes + 2 MB of candidate rows | −87% |
| 2a | Events step shuffle write (dev) | 430 MB | 207 MB | −52%; the rest is the write's shuffle (fix 4) |
| 2a | Events step executor run time (dev) | 388 s | 325 s | −16% |
| 2a | Events step wall (dev) | 202.6 s | 152.2 s | −25% |
| 2a | Whole dev rebuild, host wall | 423 s | 329 s | −22% (one pair; supporting only) |
| 2a | Spill (dev, every step) | 0 | 0 | none either side at dev size |

**Fix 2a, hypothesis:** sorting every event to find 0.4% repeats is the largest cost of the rebuild; ranking only ids whose hash repeats removes most of that shuffle without changing any outcome. **Held on dev.** The duplicate check's shuffle fell from 231 MB to 30 MB. Every raw event has the same outcome as the rank-everything rule (2,165,073 rows, 0 differ; `evidence/phase4_fix2a_check_classify_equals_reference_before.txt`, `evidence/phase4_fix2a_check_classify_equals_reference_after.txt`), the crafted cases pass under forced hash collisions (`evidence/phase4_fix2a_check_classify_events_before.txt`, `evidence/phase4_fix2a_check_classify_events_after.txt`), the rebuild reconciles (row ids 0/0/0), and month 2026-02, where all the duplicates are, equals the full rebuild including its 8,242 rejected repeats (compare PASS, same fingerprint). Cost seen: the raw files are now read twice (the hash count, then the classification; stage walls 24.7 s + 17.9 s against 37.8 s for the one old read). At dev size there is no spill either side, so the 3× spill (28,983 MB) can only be checked on the history, in the final series.

**Fix 3b, measured before it is built:** the single-task window stages that log "No Partition Defined" took 3.1 s in total (9 stages, longest 2.76 s) of a 451 s month run, so 3b can save at most 0.7% of a month run. It removes a misleading warning; it is not a speed fix (`evidence/phase4_fix3b_window_stages_month_2026-03.txt`).

**Fixes 3 and 3b (dev before/after, 4.d1):** full dev rebuild, old `f3248bf` (fix 2a) then new `cfd2dd3` (fixes 3 and 3b), back to back (`run_ab_months.sh fix3_dev f3248bf full 1 dev`; logs `evidence/phase4_fix3_dev_ab_full_old_p1.log`, `evidence/phase4_fix3_dev_ab_full_new_p1.log`; stages `evidence/phase4_fix3_dev_stages_old.txt`, `evidence/phase4_fix3_dev_stages_new.txt`). Both fixes are in one commit range, so one pair measures them together; the stages show which part each removed.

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

**Fix 3, hypothesis:** with 9,198 raw files, above Spark's default of 32 paths, every raw read starts a distributed listing job of one task per file, and that overhead is paid in the events step and again in reconcile. Listing on the driver removes it. **Held on dev.** Both 9,188-task stages are gone (89.9 s of stage wall), which accounts for the 90 s saved. The test went from FAIL to PASS with the same rows and hash (`evidence/phase4_fix3_test_before.txt`, `evidence/phase4_fix3_test_after.txt`).

**Fix 3b, result:** as bounded above, it is not a speed fix. The single-partition window stages are replaced by hash numbering with a collision check (`evidence/phase4_fix3b_test_before.txt`, `evidence/phase4_fix3b_test_after.txt`). The warnings are gone, and the reconcile step reads the raw files once fewer, not once more.

- Conditions: the steps the fixes do not touch matched: order lines 50 / 50 s executor time, corrections 18 / 17 s. Promo performance was 17 / 13 s, a 4 s difference on a small step.
- Correctness: both runs balance in every source and month, with 0 missing, 0 written twice and 0 without a raw ancestor. Month 2026-02 reprocessed alone equals the new rebuild in all 24 months (compare PASS, `evidence/phase4_fix3_dev_month_2026-02_compare.txt`).

**Fix 4 (dev before/after, 4.d1): measured, not kept.** Full dev rebuild, old `cfd2dd3` (fixes 1-3b) then new `0d73b9f`, back to back (`run_ab_months.sh fix4_dev cfd2dd3 full 1 dev`; logs `evidence/phase4_fix4_dev_ab_full_old_p1.log`, `evidence/phase4_fix4_dev_ab_full_new_p1.log`; stages `evidence/phase4_fix4_dev_stages_old.txt`, `evidence/phase4_fix4_dev_stages_new.txt`). The new code wrote events with the Iceberg write option `distribution-mode=none`, so there was no shuffle by month, then compacted each month back to one file (`rewrite_data_files`). The test went from FAIL to PASS on a throwaway table (`evidence/phase4_fix4_test_before.txt`, `evidence/phase4_fix4_test_after.txt`). The code was reverted after this run.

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

### Shuffle partitions and adaptive execution, before / after (dev, 2026-12-18)

**Question:** do Spark's two main shuffle settings, left at their defaults so far, cost time? `spark.sql.shuffle.partitions` is 200 by default; adaptive query execution (AQE) is on by default and merges small shuffle partitions after each stage. Neither was set by the pipeline (`config.spark_session` sets only the time zone and the read split sizes).

**Method:** `work/jobs/run_conf_ab.sh`. The same commit (725e9eb) on both sides; only a `--conf` on `spark-submit` differs. Dev full rebuilds (2,156,785 events), 3 back-to-back pairs per setting, order alternated (A then B, B then A, A then B). 4 CPU / 6 GB, Spark 4.1.2 local mode. Host wall time per run from the log's HOST line; step times from the job's END lines. Every one of the 12 runs reconciled with no mismatch (`gate mismatches none`). Logs: `evidence/phase7_conf_shuffle64_full_{A,B}_p{1,2,3}.log`, `evidence/phase7_conf_aqe_full_{A,B}_p{1,2,3}.log`.

| Setting | Pair 1 | Pair 2 | Pair 3 | Median | Events step, median | Change |
|---|---|---|---|---|---|---|
| default (200 shuffle partitions) | 255 s | 262 s | 252 s | 255 s | 136.3 s | |
| `spark.sql.shuffle.partitions=64` | 236 s | 215 s | 225 s | 225 s | 123.4 s | **−30 s (−11.8%)**; faster in 3 of 3 pairs, by 19 to 47 s |
| default (AQE on) | 285 s | 238 s | 228 s | 238 s | 129.9 s | |
| `spark.sql.adaptive.enabled=false` | 280 s | 272 s | 261 s | 272 s | 136.6 s | **+34 s (+14.3%)**; slower in 2 of 3 pairs (+34, +33 s), 5 s faster in pair 1 |

**What this shows:**
- **AQE stays on** `[high]` on dev. Turning it off cost 34 s at the median, mostly in the corrections step (median 11.1 s on, 20.4 s off) and the events step. Without AQE's merging, the small `promo_windows` table (666 rows) was written as 190 files instead of 1 (`evidence/phase7_rollback_rehearsal_dev.log`, table history). The output was otherwise unchanged: the golden check passed on the last AQE-off rebuild (same log, step 1).
- **64 shuffle partitions are faster on dev, but the setting is not adopted yet.** Dev is 2% of the history (2,156,785 of 107,493,310 events). On the history the events write shuffle is 8,917 MB (redesign section), so 64 partitions would mean about 140 MB per task against about 45 MB with 200 `[med]`, with a risk of spill under 6 GB `[guess]`. The two defaults differ in the same direction across all 3 pairs, but a dev gain does not prove a history gain.
- **Checked on the history month 2026-03** (same script, 2 alternating pairs, 4 CPU / 6 GB, all 4 runs reconciled with no mismatch; `evidence/phase7_conf_shuffle64m_2026-03_{A,B}_p{1,2}.log`): default 283 and 280 s (median 281.5 s), 64 partitions 252 and 259 s (median 255.5 s). **−26 s (−9%)**, faster in both pairs. The gain is mostly the order-lines step (39.7 and 38.0 s against 23.6 and 25.4 s), then corrections and reconcile; the events step is unchanged (about 66 s). No spill showed in the step times.
- **Adopted in the code on 2026-12-18** (`SHUFFLE_PARTITIONS = "64"` in `work/jobs/config.py`, PHASES 7.p10), then re-timed as series final3 (section "Series final3"): month median 259 s against 278 s at 200; rebuild median 1,240.5 s against 1,217 s, no gain, with the events step growing run by run. Both targets are still missed. Why 64 is kept despite the rebuild: section "Series final3".
- **The default side differs between the two series** (255 against 238 s median) with the same code and setting: the run-to-run spread on dev is about 7%, which is why only within-pair differences are compared.
- **Output equality:** every run reconciled; the golden fingerprints were checked only after the AQE-off series, not on the 64-partition output `[med]` that it is equal.
- **The 64-partition dev concern was not borne out on the history month** (above); a full history rebuild at 64 was not run.

### Final timed series (tuned code, events by day; targets missed)

What was timed: the code as submitted (fixes 1, 2a, 3 and 3b; the mid-lab change, so every event is written by day under decision 5.5).

- **Method:** `work/jobs/run_final_series.sh`, started 2026-12-17 00:19:46 UTC, ended 02:47:36 UTC. It ran 4 full rebuilds of the history, then 4 runs of month 2026-03, one at a time. It refuses to start if another Spark job is running or the limits are not 4 CPU / 6 GB, and it stops at the first failure.
- **Conditions:** Spark 4.1.2, local mode, 4 CPU / 6 GB, sleep off. The Windows event log shows one power event in the window, a wake at 00:09:04, ten minutes before run 1 started, so no timed run was interrupted.
- **Logs:**
  - `evidence/final_rebuild_history_run1.log`, `evidence/final_rebuild_history_run2.log`, `evidence/final_rebuild_history_run3.log`, `evidence/final_rebuild_history_run4.log` and `evidence/final_month_history_2026-03_run1.log`, `evidence/final_month_history_2026-03_run2.log`, `evidence/final_month_history_2026-03_run3.log`, `evidence/final_month_history_2026-03_run4.log`;
  - `evidence/final_month_check.log`;
  - `evidence/final_series_console.log`;
  - stages of rebuild run 2 and month run 2 in `evidence/final_rebuild_history_run2_stages.txt`, `evidence/final_month_history_2026-03_run2_stages.txt` (step boundaries `evidence/final_eventlog_steps_final_month_history_2026-03_run2.txt`, `evidence/final_eventlog_steps_final_rebuild_history_run2.txt`).
- **Correctness:** every run exited 0. Every rebuild balanced in all reconciliation units, with row ids 0/0/0 and 1,884 corrections applied with 0 reason mismatches. Month 2026-03 run alone equals the fourth full rebuild in every group of every table (24 of 24 months, files 31 -> 31). The `before_corrections` tag is unchanged (compare PASS, `evidence/final_month_check.log`).

| Run, 4 CPU / 6 GB | Run 1 (first) | Run 2 | Run 3 | Run 4 | Median of 4 | Median of the 3 repeats | Worst | Target |
|---|---|---|---|---|---|---|---|---|
| Full rebuild, host wall | 1,867 s | 1,871 s | 1,858 s | 1,840 s | **1,862.5 s** | 1,858 s | 1,871 s | 1,200 s: **missed**, 1.55× |
| Month 2026-03, host wall | 297 s | 290 s | 309 s | 291 s | **294 s** | 291 s | 309 s | 180 s: **missed**, 1.6× |

Steps, before tuning (one run, Phase 3, by month) against the final series (median of 4, by day):

| Step | Rebuild before | Rebuild final | Change | Month 2026-03 before | Month final | Change |
|---|---|---|---|---|---|---|
| schema gate | 4.9 s | 5.8 s | +0.9 s | n/a | 0.4 s | |
| reference | 11.6 s | 11.1 s | −0.5 s | n/a | n/a | |
| events | 1,413.6 s | 1,303.7 s | −8% | 105.5 s | 69.5 s | −34% |
| order lines | 106.8 s | 109.7 s | +3% | 36.1 s | 39.7 s | +10% |
| corrections | 65.6 s | 70.5 s | +7% | 65.6 s | 77.5 s | +18% |
| reconcile | 397.2 s | 305.0 s | −23% | 68.7 s | 42.9 s | −38% |
| promotion lift | 34.8 s | 45.5 s | +31% | 35.3 s | 47.6 s | +35% |
| **host wall** | **2,044.6 s** | **1,862.5 s** | **−9%** | **326 s** | **294 s** | **−10%** |

The two sides differ in more than the fixes: the final series writes events by day (730 files) where the baseline wrote them by month (24). The baseline is one run.

**Why the rebuild is still slow** (rebuild run 2, 1,871 s, from its event log):
- **The events step alone (1,303.7 s median) is longer than the whole 1,200 s budget.** The 4 cores are busy throughout: 5,116 s of executor time in 1,306.9 s of step wall.
- **Fix 2a held on the history, but its saving went into spill.**
  - The shuffle written by the events step fell from 20,807 MB to 11,125 MB (−47%).
  - The step now spills 4,546 MB to disk where the untuned run spilled none: the duplicate check's stages 27, 29 and 30 spill 683, 1,931 and 1,931 MB.
  - Executor time fell only 4% (5,328 s to 5,116 s).
- **The largest stage is the first action on the cached classification:** stage 33, `require_known_event_types` at `load_events.py:145`. It ran 566.8 s over 503 tasks, with a median task of 0.9 s, a longest task of 107.0 s, and 125.3 s of garbage collection.
  - The cache does not fit the 2.2 GiB of storage memory, so Spark writes part of it to disk. Each rebuild of the series logged 255–261 "Persisting block … to disk instead" warnings; the untuned runs logged 0 (Phase 3 run 1) and 159 (Phase 4 run 2).
  - The 3 later reads of the cache take 10.0–20.7 s each (stages 35, 42 and 47).
- **Writing 730 day partitions:** 425.4 s of stage wall (stage 37 at 147.0 s, shuffling 9,780 MB; stage 40 at 278.4 s, 28 tasks of median 39.8 s and longest 49.0 s).
- **Reconcile:** 305 s; its anti-join stage 278 spills 1,190 MB to disk (818 MB untuned).
- **Promotion lift reads more after the change:** 124 MB of input in the rebuild against 10 MB untuned, and +10.7 s of step wall. The cause is not known `[guess: the day layout gives the windowed reads more files to open]`.

**Why the month is still slow:** the events (69.5 s) and reconcile (42.9 s) steps now touch only month M. The corrections (77.5 s) and promotion-lift (47.6 s) steps still recompute the whole history on every month run (`lines 5,089,479` and `promotions=74` in every month log).

**Not done, and what each would need** (decision: record the misses and move to Phases 6–7, student, 2026-12-17):
- **Month:** limit corrections to month M, and recompute only the promotions whose windows touch M (fix 6). Together they might save about 90 s `[guess]`. That would leave about 200 s, still over 180 s and with no margin for 3×.
- **Rebuild:** the events step needs about 660 s cut on its own before any other step counts. The three measured parts (cache build 566.8 s, day write 425.4 s, duplicate check with its spill) would each need a change of its own. None is designed or measured.
- **The cache spill:** left as it is. Smaller or disk-only caching could save tens of seconds `[guess]`, but not the 660 s the rebuild is over. Removing the cache would recompute the classification for each of its 3 reuses.
- **3× with the tuned code:** not run (plan 4.d4, time). The untuned rebuild grew 2.83× from 1× to 3× (5,796 / 2,044.6 s). At that ratio the tuned rebuild would take about 1,862.5 × 2.83 ≈ 5,300 s at 3× `[guess: the tuned code may scale differently, because its spill is new]`.

The rebuild items above were then taken up as the redesign below; the month items were not.

### Redesign of the events step, and the final redesign series

**Why:** the first final series showed the events step alone (1,303.7 s) longer than the whole 1,200 s budget, with a cache that spilled to disk and two full shuffles of every event to find 0.4% repeats. The root causes and the estimates for each change are in `evidence/final_root_causes.md`. The changes R1–R4 there became STEPs 1–4.

**Method, different from the dev pairs above:**
- **STEP 0, a golden reference before any change:** fingerprints of every curated table per month, and every row of the promotion table, taken from the pre-redesign build (`work/tests/golden_snapshot.py`, tag `pre-redesign`). `work/tests/check_golden.py` must PASS after every gate, so no step may change a number. Its negative test proves it catches a changed row (`work/tests/check_golden_detects_changes.py`).
- **Probes before building** (`work/jobs/run_probes.sh`, history, 4 CPU / 6 GB):
  - P1: rewriting the 107,493,310 cleaned events into a new day-partitioned table, with no other work, took 340.5 s (730 files; `evidence/probe_p1_write_floor.log`). That is the floor for the events step under this layout.
  - P2 and P3: a raw row's position in its file is stable, and keeping the lowest file number keeps the same copy as keeping the lowest path (0 differences on dev and history).
  - P4: the same month run twice differed by 9 s (3.3%), the noise to expect between back-to-back runs.
- **Each STEP:** tests written first and failing (the "before" is kept in `evidence/step3_test_before.txt`, `evidence/step4_test_before.txt`), then the dev chain (rebuild reconciles, golden PASS, a month equals the rebuild), then a **gate** on the history: 1 first + 2 repeat rebuilds, or 1 run for gate 2 (`run_probes.sh gate N`), golden PASS, stages from every run's event log. One change per gate.
- All gates: Spark 4.1.2, local mode, 4 CPU / 6 GB, sleep off.

**Before / after, per STEP (history, 4 CPU / 6 GB, medians unless one run):**

| STEP | Change | Measure | Before | After | Held? |
|---|---|---|---|---|---|
| 1 | Store a file number and row position (`file_id`, `row_index`, `raw_key`) instead of the file path in every event | write shuffle (map side) | 9,780 MB | 10,357 MB (+5.9%) | **no:** rebuild 1,862.5 → 1,871 s. The path text compressed to almost nothing in the shuffle `[med]`. Kept: STEP 4 needs the integer row key |
| 2 | Count the repeated id hashes once, kept with `localCheckpoint`; read splits 16 MB | hash-count stages | 2 stages, 46.0 + 95.0 s | 1 stage, 62.9 s | **no:** rebuild 1,909 s (one run); the slowest read task fell 19.2 → 4.7 s, but the read stage was not the limit |
| 3 | Remove duplicates in one shuffle: rows go to one task per day, are grouped by every business column, and the first delivered copy is kept (`min(raw_key)`); no cache; write without a second shuffle (`write.distribution-mode=none`, fanout) | events step | 1,308.2 s (gate 2) | 818.9 s | **yes:** rebuild 1,871 → 1,384 s (−26%); the 552.7 s cache stage and its disk writes are gone; write shuffle 10,357 → 8,917 MB; 0 spill in the dedupe and write stages; 730 files for 730 days |
| 4 | Reconcile events per file: footer row counts against one narrow aggregate of curated events plus rejects (count, sum and sum of squares of row positions, min, max); the exact row-id join only for a file that does not balance | reconcile step | 313.1 s, 1,190 MB spill | 134.1 s, 0 spill | **yes:** rebuild 1,384 → 1,254 s |

Sources: `evidence/gate1_rebuild_history_run1.log`, `evidence/gate1_rebuild_history_run2.log`, `evidence/gate1_rebuild_history_run3.log`, `evidence/gate2_rebuild_history_run1.log`, `evidence/gate3_rebuild_history_run1.log`, `evidence/gate3_rebuild_history_run2.log`, `evidence/gate3_rebuild_history_run3.log`, `evidence/gate4_rebuild_history_run1.log`, `evidence/gate4_rebuild_history_run2.log`, `evidence/gate4_rebuild_history_run3.log` and `evidence/gate4_rebuild_history_run3_stages.txt`, `evidence/gate1_golden_history.txt`, `evidence/gate2_golden_history.txt`, `evidence/gate3_golden_history.txt`, `evidence/gate4_golden_history.txt` (all PASS), `CLAIMS.md` (Redesign rows), `evidence/final_root_causes.md` (Gate 1–4 results). The STEP 3 precondition, that copies of an event id are identical in every business column, holds on dev and on the history (107,493,893 distinct business rows = 107,493,893 distinct ids; `evidence/step3_precondition_dev.txt`, `evidence/step3_precondition_history.txt`). The build does not re-check it on every run. If a future export broke it, the later copy would land both in the table and in `rejects` (the rejects still rank by event id), and the reconcile gate would fail the run with that row written twice `[med: reasoned from the code; the doubled-row case itself is tested, `work/tests/check_reconcile_fingerprints.py` check 5]`.

STEPs 1 and 2 are failed experiments, kept here with their numbers. Neither made the rebuild faster. STEP 1 was kept because STEP 4 depends on it. STEP 2 was kept because it removes repeated work, even though the time did not reach the wall clock.

**The final redesign series** (`SERIES=final2 REBUILDS=3 MONTH_RUNS=3 work/jobs/run_final_series.sh` at commit `de07d35`, 2026-12-17 15:08–16:25 UTC; 4 CPU / 6 GB, sleep off; the Spark container restarted just before, so run 1 is a first run):

| Run, 4 CPU / 6 GB | Run 1 (first) | Run 2 | Run 3 | Median of 3 | Worst | Target |
|---|---|---|---|---|---|---|
| Full rebuild, host wall | 1,217 s | 1,145 s | 1,240 s | **1,217 s** | 1,240 s | 1,200 s: **missed by 17 s** |
| Month 2026-03, host wall | 277 s | 282 s | 278 s | **278 s** | 282 s | 180 s: **missed by 98 s** |

- **Correctness:** every run exited 0 and reconciled, with 0 unbalanced files. Month 2026-03 run alone equals the third rebuild in every group of every table; the other 23 months are unchanged (files for 2026-03: 31 → 31; `evidence/final2_month_check.log`). The `before_corrections` tag is unchanged. Golden check PASS, 10 of 10 tables (`evidence/final2_golden_history.txt`).
- **Logs:** `evidence/final2_rebuild_history_run1.log`, `evidence/final2_rebuild_history_run2.log`, `evidence/final2_rebuild_history_run3.log`, `evidence/final2_month_history_2026-03_run1.log`, `evidence/final2_month_history_2026-03_run2.log`, `evidence/final2_month_history_2026-03_run3.log`; stages of all six runs in `evidence/final2_month_history_2026-03_run1_stages.txt`, `evidence/final2_month_history_2026-03_run2_stages.txt`, `evidence/final2_month_history_2026-03_run3_stages.txt`, `evidence/final2_rebuild_history_run1_stages.txt`, `evidence/final2_rebuild_history_run2_stages.txt`, `evidence/final2_rebuild_history_run3_stages.txt`.

**Series final3: the submitted code, with 64 shuffle partitions** (`SERIES=final3 REBUILDS=4 MONTH_RUNS=4 bash work/jobs/run_final_series.sh` at commit `1f28656`, 2026-12-18 08:53–10:36 UTC; 4 CPU / 6 GB; 1 first run + 3 repeats each). Every run exited 0 and reconciled with no mismatch; the month equals the rebuild and the other months are untouched (`evidence/final3_month_check.log`, PASS); golden check PASS afterwards, 74 of 74 promotion rows equal (`evidence/final3_golden_history.txt`).

| Run, 4 CPU / 6 GB | Run 1 (first) | Run 2 | Run 3 | Run 4 | Median of 4 | Target |
|---|---|---|---|---|---|---|
| Full rebuild, host wall | 1,198 s | 1,202 s | 1,279 s | 1,307 s | **1,240.5 s** | 1,200 s: **missed by 40.5 s** |
| Events step (of the rebuild) | 879.7 s | 865.3 s | 928.5 s | 983.0 s | 904.1 s | |
| Month 2026-03, host wall | 243 s | 256 s | 262 s | 269 s | **259 s** | 180 s: **missed by 79 s** |

- **64 partitions did not speed up the rebuild** in this series: 1,240.5 s against 1,217 s at 200, within the spread of either series (1,145–1,240 s and 1,198–1,307 s). The steps after events were not slower (reconcile 110.5–120.5 s against 121–129 s at 200), but the events step grew run by run, from 865.3 s to 983.0 s. Cause not found `[guess: the laptop slowing under 100 minutes of sustained load]`.
- **Why 64 is kept, and what it costs** (student decision, 7.p12; no new runs). Measured: the month gains twice, −26 s in the A/B (281.5 → 255.5 s) and −19 s between series (278 → 259 s). The rebuild does not gain: 1,217 s at 200 against 1,240.5 s at 64, with overlapping ranges (1,145–1,240 and 1,198–1,307 s); its events step median went from 837.8 to 904.1 s. The event log of final3 rebuild run 2 shows why `[high]`: the events write stage ran 64 tasks of median 22.4 s and longest 54.0 s, spilled 5,650 MB to disk and took 428.0 s, against 169 tasks of 8.2 / 23.5 s, no spill and 377.9 s in final2 run 2 at 200 (`evidence/final3_rebuild_history_run2_stages.txt`, stage 9; `evidence/final2_rebuild_history_run2_stages.txt`, stage 36). Fewer, larger tasks on the 8,917 MB write shuffle overflow memory. The run-by-run rise of the events step (879.7, 865.3, 928.5, 983.0 s) under about 100 minutes of continuous load adds to it, and the two effects are not separated. 64 stays as submitted because the month gain is measured twice, the rebuild misses its target at either setting, and any change needs a new timed series. Cost if wrong: about 24–66 s per rebuild (the median difference of 23.5 s up to the events-step difference of 66.3 s). Next step, not done: a setting per scope (200 for the rebuild, 64 for the month), measured in alternating pairs.
- **The month got 19 s faster** (259 against 278 s), in line with the month A/B (−26 s). It still misses 180 s; the remaining cost is mostly the corrections and promotion steps that redo the whole history (65.3–68.4 s and 42.2–48.3 s per run), which STEP 5 would scope to the month.
- **Correctness (final3):** every run exited 0 and reconciled; the month check ends `RECONCILE 20261218T103159Z-c412c2ef: rows 2, unbalanced 0` and `PASS` (`evidence/final3_month_check.log`); the golden check after the series: `PASS promo_performance: 74 golden rows, 74 now; golden EXCEPT now = 0, now EXCEPT golden = 0` (`evidence/final3_golden_history.txt`).
- Logs: `evidence/final3_rebuild_history_run{1,2,3,4}.log`, `evidence/final3_month_history_2026-03_run{1,2,3,4}.log`.


Steps across the three measured states (median of each series; untuned is one run):

| Step | Rebuild untuned | Rebuild first final | **Rebuild redesign** | Month untuned | Month first final | **Month redesign** |
|---|---|---|---|---|---|---|
| events | 1,413.6 s | 1,303.7 s | **837.8 s** | 105.5 s | 69.5 s | **65.0 s** |
| order lines | 106.8 s | 109.7 s | **97.4 s** | 36.1 s | 39.7 s | **38.4 s** |
| corrections | 65.6 s | 70.5 s | **69.4 s** | 65.6 s | 77.5 s | **71.9 s** |
| reconcile | 397.2 s | 305.0 s | **123.4 s** | 68.7 s | 42.9 s | **42.2 s** |
| promotion lift | 34.8 s | 45.5 s | **42.5 s** | 35.3 s | 47.6 s | **45.8 s** |
| **host wall** | **2,044.6 s** | **1,862.5 s** | **1,217 s (−40% from untuned)** | **326 s** | **294 s** | **278 s (−15%)** |

**Where the rebuild's 1,217 s go (final2, 200 partitions)** (rebuild run 2, `evidence/final2_rebuild_history_run2_stages.txt`):
- The events step is 837.8 s at the median, 497 s above the 340.5 s write floor of probe P1.
- Its largest stage is the group-and-write: 377.9 s, 169 tasks, 8.2 s median and 23.5 s longest, 0 spill.
- The shuffle that feeds it writes 8,917 MB (stage 34, 154.7 s).
- **The only spill left in the rebuild** is the hash count (stage 32): 20 tasks, 52.7 s, 1,931 MB to disk.
- Reconcile is 123.4 s. Its largest stages are a 689-task read of the raw footers (41.2 s) and the curated aggregate (50.9 s).

**Run-to-run spread:** the three rebuilds ran the same stages with the same task counts. The group-and-write stage alone took 386.1, 377.9 and 441.2 s. Gate 4 showed the same: 1,154 to 1,384 s with an unchanged plan. A median 17 s over the line sits inside that spread. The honest reading is "at the target, with no margin", not "under it" `[high for the numbers; med for the reading]`. The cause of the spread is not known `[guess: host heat, or the Docker disk image growing by about 2 GB per rebuild]`.

**Why the month is still 278 s (final2, 200 partitions; 259 s in final3):** two steps still redo the whole history on every month run, by design of the first build:
- Corrections re-apply and verify all 1,884 corrections against every order line: 71.9 s.
- Promotion lift rebuilds all 74 promotions from all 107.5 M events: 45.8 s. Stage 363 alone reads 107.5 M rows.
- Together that is 117.7 s of the 278 s. The month-only steps (events, order lines, reconcile) take 145.6 s.

**Not done** (student decision, 2026-12-17: run the final series and write up, rather than build STEP 5):
- **STEP 5, the month speed-up:** scope the corrections to the month's lines (M1), and recompute only the promotions whose windows touch the month (M2). Estimated saving 80–100 s `[guess]`, which would bring the month to about 180–200 s. That is at the target at best, with no margin for 3×.
- **The rebuild's remaining spill** (the 1,931 MB hash count): not changed. It costs about 55 s of stage time; removing it would put the median a little under 1,200 s, still with no margin `[guess]`.
- **A tuned 3× run:** not run. At the untuned growth ratio (2.83×) the rebuild would take about 3,440 s at 3× `[guess]`. Even then, 1,200 s at 3× would need about a 3× faster rebuild on the same 4 CPU / 6 GB. ADR-005 weighs what that means for the engine choice.

### Gap to the targets, and what would close it

- **Rebuild:** the gap is 40.5 s (final3, 1,240.5 s) or 17 s (final2, 1,217 s). The normal-path reconcile takes 110–129 s of it (110.5–120.5 s in final3, 121–129 s in final2). A counter-based reconcile would check, per source, footer row counts = kept + dropped by reason + quarantined by reason, from the counters the job already collects, and run the per-file fingerprints only on a mismatch or with `--deep-reconcile`. It would remove most of the reconcile step `[guess: about 100 s]`, enough to close the gap, at the price of a weaker check on a normal run (totals by reason instead of every file's rows).
- **One month:** the gap is 79 s (final3, 259 s). Corrections (60–75 s) and the promotion table (34–48 s) still redo the whole history on every month run. STEP 5 would scope both to the month: corrections only for the month's order lines, and only the promotions whose windows touch the month. It would likely close the gap `[guess]`.
- **Why not built:** time. Each is a day or more of work plus a new timed series.
- **What it does not affect:** correctness. Every run reconciles, the golden check passes and a month run equals the rebuild. ADR-005's verdict (one small machine is enough for the answer) does not depend on these targets.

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
- **Amended later (decision 5.5, ADR-004):** the submitted `events` table is by day, not by month: 730 files of 2.46 MB on average (`evidence/gate3_files_history.txt`). This experiment prices that choice. Module 5B's full read is about 2.05 s slower (16.27 against 14.22 s), with about 730 files instead of 24–33. A promotion's windows get faster (0.23 against 0.44 s), and the 90-day query is unchanged. It was accepted because a rebuild from the raw exports writes in the current spec, so keeping months would have meant undoing the mid-lab change (ADR-004, amendment for decision 5.5). The four queries were rerun on the final table on 2026-12-18 (next section).
- **Not used:** the stage input bytes. Iceberg reads report almost none (54,550 bytes for q1 on base), so that column is not a measure of data read here. The scan metrics above are.

### Layout queries rerun on the final table (2026-12-18)

**Why:** the Phase 4 experiment measured the table before decision 5.5. The submitted `events` table is by day, so its cost had to be measured, not inferred.

**Method:** the same `work/jobs/layout_queries.py`, read-only, with base = the submitted `lake.kk.events` (730 day files, 1,797.5 MB) against the unchanged Phase 4 copies. History, 4 CPU / 6 GB, 1 cold run and 3 warm runs per query, layout order rotated. Run twice, back to back (2026-12-18, ended 04:54:39 and 05:02:50 UTC). Both runs PASS: every layout returned the same answers to every query. Sources: `evidence/phase7_layout_queries_final_history_run1.{log,json}`, `evidence/phase7_layout_queries_final_history_run2.{log,json}`.

**Results, warm medians, run 2 (run 1 in brackets):**

| Layout | q1 last 90 days | q2 one promotion | q3 one month | q4 full history |
|---|---|---|---|---|
| submitted: day, zstd (730 files) | 3.19 s (3.98) | 0.28 s (0.79) | 0.36 s (0.93) | 16.86 s (28.16) |
| day copy, Phase 4 (730 files) | 2.60 s (2.85) | 0.23 s (0.24) | 0.40 s (0.45) | 16.66 s (18.75) |
| month, snappy (32 files) | 2.31 s (2.92) | 0.46 s (0.66) | 0.53 s (0.64) | 14.39 s (18.84) |
| month, zstd, small files (626 files) | 2.32 s (3.44) | 0.70 s (0.61) | 0.33 s (0.42) | 14.74 s (17.77) |

**What this shows:**
- **The day layout's cost holds on the final table:** the full read is 2.47 s slower than by month (16.86 against 14.39 s, run 2), against 2.05 s measured in Phase 4 `[high]`. The month-zstd base of Phase 4 no longer exists; the snappy copy stands in for it, because in Phase 4 the two differed by 0.30 s on this query (14.52 against 14.22 s).
- **A promotion's windows stay faster by day:** 0.28 against 0.46 s.
- **Run 1 is not used for the comparison.** Its submitted-table full read (28.16 s, worst 37.23 s) did not repeat in run 2 (16.86 s), and every layout was slower in run 1. The cause was not found `[guess]`: other load on the host. Both runs are kept.
- **The submitted table is slower than the day copy on q1 in both runs** (3.19 against 2.60 s; 3.98 against 2.85 s). Not explained `[guess]`. One guess was ruled out: both tables have one row group per file and neither is sorted (`evidence/phase7_layout_file_shape.txt`, `work/jobs/adhoc/layout_file_shape.py`). The submitted table carries 3 manifests and 31 snapshots against 1 and 1, and one more column (18 against 17); none of these was tested. Worth at most about 1 s on one query.
- **The decision stands** (ADR-004, amendment for decision 5.5): the measured cost of the day layout is about 2–2.5 s on a full read, at today's volume.

### Mid-lab change: maintenance with two partition specs (known limit, fixed 2026-12-18)

**What happened (full history, 2026-12-16, 4 CPU / 6 GB):**
- After the change, `events` held two specs: 32 files by month (23 months) and 28 files by day (2026-02, reprocessed after the change).
- Maintenance compacts each spec into itself, so no old month is moved to days (check M1 PASS, `evidence/phase5_history_run.log`).
- But the month-spec call rewrote all 32 old files (2,239,309,382 bytes) into 27, months that already had one file included.
- It took 613.8 s, against 213.3 s for the same table in Phase 3, which rewrote 16 files into 7 and left single-file months alone (`evidence/phase3_step7_maintenance_history.json`).
- 4 months ended with 2 files instead of 1 (`evidence/phase5_history_events_files_after_maintenance.txt`).
- Content is unchanged: every month's row count and hash, and the 90-day answer, match the capture taken before the change (check M2 PASS).

**Cause, confirmed 2026-12-18 `[high]`:** a throwaway catalog under `work/scratch`, never the lake, with 3 single-file months and one 2-file month (`work/probes/probe_two_spec_compaction.py`; `evidence/phase7_two_spec_compaction_probe.txt`):
- T1, one spec, one call: only the 2-file month is rewritten.
- T3, two specs, one call per month: only the 2-file month is rewritten.
- T4, two specs, one call per spec, with the time ranges joined by OR and `output-spec-id`: every old file is rewritten, single-file months included. This is what ran on the history. One call over several months plans them as one group, so a month with one file is rewritten with the others.

**A second bug the probe found (T2), never run on the lake `[high]`:** when the table had evolved but all its files were still in the old spec, `compact()` took its one-spec path, which writes in the current spec. Every old month would have been re-partitioned by day. On the history both specs held files when maintenance ran, and the submitted table holds day files only, so this path never ran there.

**Fix (2026-12-18, tests first):** `compact()` now compacts an evolved table one spec and one calendar month at a time, each into its own spec. Two checks were added to `work/tests/check_compaction_keeps_old_spec.py`: a single-file old month is not rewritten (check 5), and an evolved table whose files are all in the old spec keeps them there (check 6). Both FAIL on the old code and PASS on the new (`evidence/phase7_compaction_test_before.txt`, `evidence/phase7_compaction_test_after.txt`). The probe after the fix rewrites only the multi-file months in T2 and T4 (`evidence/phase7_two_spec_compaction_probe_after_fix.txt`). The history figures above are from the old code; maintenance on the history was not rerun.

**Why it was not fixed at first (student decision, 2026-12-16):**
- Correctness is not affected, only maintenance time and rewritten bytes.
- Under decision 5.5 the final timed rebuilds write every month by day, so the submitted table has one spec. Its maintenance takes the single-spec path, which is the Phase 3 behaviour.
- Cost while it was unfixed: about 400 s more per maintenance run while a table held two specs, and 2.2 GB rewritten each time.

### The Phase 1 guess against the measured verdict

The guess was written on 2026-12-15, before any Phase 2 measurement (`evidence/phase1_spark_guess.md`, not edited since). Each of its three points against what was measured:

| Phase 1 guess `[guess]` | Measured | Held? |
|---|---|---|
| Adwoa's Pandas script runs out of memory at 2 CPU / 2 GB on the full history | killed after 29.0–37.0 s, 3 of 3 runs ("Where and why the analyst's Pandas script fails") | yes |
| A single-machine column engine gives the same table in minutes, today and at 3× | DuckDB at 2 CPU / 2 GB: 221.6 s today, 818.3 s at 3× (medians of 3 repeats), 74 of 74 rows equal to Spark at both volumes; version 1 ran out of memory at 3× and had to work a month at a time | yes, with one change: it had to process month by month |
| Spark on one machine stays for the curated history; no cluster | ADR-005: one small machine is enough for Nana's answer; Spark kept for the asset's table work. Full rebuild median 1,217 s at 4 CPU / 6 GB, 17 s over the 20-minute target | yes; the time target itself was missed narrowly |

What the guess did not foresee: the job's time went into checking and correcting the data (repeat checks, row-by-row reconciliation), not into computing the lift (`runtime_report.md`, "Why the Spark build is slow").

## Caveats

- **The untuned Spark figures are single runs.** The measurement rule is one first run and at least 3 repeats; the final series follows it (1 first + 3 repeats each), the untuned baseline it is compared with does not. The rebuild and the months are repeated in Phase 4 before any before/after claim. The same events step took 37 min 18 s in an earlier run (step 2, 2026-12-15) and 23 min 34 s here. The cause is not known `[guess: operating-system file cache, or other load on the laptop]`.
- **The final redesign series has 1 first run + 2 repeats, not 3 repeats.** The measurement rule asks for at least 3 repeats; the redesign plan cut it to 2 for time (1 h 17 min for the series). With 3 runs the median is the middle run, so one more slow run could move it. The gates show how far: gate 4's three rebuilds spread from 1,154 to 1,384 s with the same code. The rebuild verdict is therefore stated as "at the target, with no margin".
- **The redesign gates run 1 first + 2 repeats** (gate 2: one run). Each gate's before is the previous gate on the same day, not a back-to-back pair, so a step change smaller than the spread (about ±10% between gate runs) is not claimed. STEPs 3 and 4 moved their own step by 37% and 57%, well outside it.
- **Spark UI evidence comes from the event logs,** parsed into text, not from screenshots. The history server (`docker compose --profile history up -d spark-history`) replays the same logs, if a reviewer wants the pages.
- **The parser** is `work/jobs/tools/eventlog_stages.py`. It was moved out of a scratch folder and split into functions; its output is identical to the version that produced the evidence files (`evidence/phase4_eventlog_parser_refactor_equivalence.txt`). It runs inside the Spark container, because the event logs live in the lake volume.
- **3× is replicated, not generated.** The generator stops at 2.0. The 3× copy repeats the history three times with shifted IDs: same days, same products, same customers. Real growth would add new customers and products; that does not change the volume per day, which is what the timings depend on `[med]`.
- **The history-server container** used about 42% of one CPU during the 3× run. Docker has 8 CPUs and Spark is pinned to 4, so it should not have slowed the run `[med]`.
- **Spill figures:** the "spill to disk" column is bytes actually written to disk. Spark also reports the in-memory size of the spilled data, which is larger (11.3 GB across the reconcile step).
- **The Pandas comparison is not like for like** (see the single-machine alternative section). It answers "can one machine run the analyst's report", not "can one machine build the curated history".
