# ADR-006: Uneven tasks are measured on every timed run and fixed only where they cost time; no salting

- **Current state (2026-12-18):** Unchanged. Uneven tasks were measured on every timed series. After the redesign, no stage has a longest task over 3× the median and over 30 s, so nothing is salted.
- **Status:** Accepted (approved by the student, 2026-12-16, on condition that every claim is factual and provable; each figure below names its evidence). Written on untuned single runs; re-measured on 2026-12-17 on the final timed series (tuned code, events by day; section "Re-measured on the final series"). The decision stands. One revisit trigger fired (the cache build stage); it is recorded and not acted on (student, 2026-12-17: record the missed targets and move to Phases 6–7). Re-measured again after the redesign (final redesign series, 2026-12-17): the stage that fired the trigger no longer exists, and no stage fires it (section "Re-measured after the redesign").
- **Date:** 2026-12-16
- **Decision owner:** the data engineer, for the student's approval.

## Context

The brief asks for a decision note on "how you dealt with uneven work across tasks" (the lab brief, line 81), and for "Spark UI evidence (stages, shuffle, spill, skew)" behind performance claims (the lab's hard rules, rule 7).

In Spark, a stage finishes when its slowest task finishes. If one task gets far more work than the others, the other cores sit idle. The usual sign is a longest task far above the median task.

**How it was measured.** Every stage of the full rebuild at 1× (run 20261216T043530Z-523e3555) and at 3× (run 20261216T082951Z-108ccf3a), and of the month 2026-03, was read from Spark's event logs. The parser is `work/jobs/tools/eventlog_stages.py` (its step boundaries: `evidence/phase4_eventlog_steps_month_history_2026-03.txt`, `evidence/phase4_eventlog_steps_rebuild_3x_108ccf3a.txt`, `evidence/phase4_eventlog_steps_rebuild_523e3555.txt`, `evidence/phase4_eventlog_steps_rebuild_run2_247ffff0.txt`); the output is in `evidence/phase4_why_slow_rebuild_523e3555_stages.txt`, `evidence/phase4_why_slow_rebuild_3x_108ccf3a_stages.txt` and `evidence/phase4_why_slow_month_history_2026-03_stages.txt`. All runs used 4 CPU / 6 GB, untuned.

### What the event logs show

Stages of 20 s or more, with at least 2 tasks, plus the month write:

| Where | Stage (1× / 3×) | Tasks (1× / 3×) | Task seconds, median / longest (1×) | (3×) | Kind of unevenness |
|---|---|---|---|---|---|
| Reading the raw events | 28 / 29 | 303 / 908 | 0.5 / 37.2 | 0.3 / 38.0 | **input size**: a few read tasks are far larger than the rest |
| Reading the raw events again, in the reconcile | 238 / 244 | 303 / 908 | 0.1 / 7.7 | 0.1 / 10.5 | input size, same cause |
| Repeat check, sort by `event_id` | 30 / 31 | 200 / 200 | 14.4 / 21.0 | 46.2 / 59.8 | even (1.3–1.5×); the 3× stage ran 2,356.5 s and spilled 28,983 MB to disk |
| Writing the events, by month | 37 / 38 | 30 / 88 | 32.9 / 43.6 | 29.8 / 45.6 | even (1.3–1.5×): months differ in size |
| Order lines, newest export | 54 / 56 | 200 / 200 | 0.8 / 4.3 | 2.6 / 10.5 | small stage; at most 10.5 s |
| Reconcile anti joins | 253, 257 / 259, 263 | 35, 29 / 98, 100 | 5.8 / 24.7; 14.4 / 17.4 | 6.3 / 16.4; 10.4 / 12.7 | mild |
| **Month 2026-03, writing its events** | 12 | 1 | 19.7 (one task) | not run | **by design**: one month is one partition, so one task writes it while 3 cores wait |

Two things are absent `[high]`:
- **No hot key.** The repeat check groups by `event_id`, which is unique except for the February repeats (F-05: 429,495 pairs, each pair at most 2 rows). Its tasks are within 1.5× of each other at both volumes (1.5× at 1×, 1.3× at 3×).
- **No spill caused by one task.** The 3× spill (28,983 MB) is in the sort, stage 31, whose 200 tasks ran 46.2 s median and 59.8 s longest. The spill comes from the volume every task holds, not from one heavy task `[med]`: the event log gives the stage total, not each task's spill.

### Re-measured on the final series (tuned code, events by day)

These figures come from rebuild run 2 (1,871 s) and month 2026-03 run 2 (290 s) of the final series, at 4 CPU / 6 GB. The stages are in `evidence/final_rebuild_history_run2_stages.txt` and `evidence/final_month_history_2026-03_run2_stages.txt`.

| Where | Untuned: tasks, median / longest | Final series: stage, tasks, median / longest | Result |
|---|---|---|---|
| Reading the raw events | 303 tasks, 0.5 / 37.2 s | stages 27 and 31, 303 tasks, 0.3 / 18.7 s and 0.2 / 17.3 s | longest read task halved (fix 3) `[high]` |
| Repeat check (fix 2a: candidates only) | 200 tasks, 14.4 / 21.0 s (all rows) | stages 29 and 30, 20 tasks, 10.9 / 13.8 s and 8.2 / 11.3 s | even; the February candidates did not pile onto one task `[high]` |
| Writing the events, full rebuild | 30 tasks, 32.9 / 43.6 s (by month) | stage 40, 28 tasks, 39.8 / 49.0 s (by day, 730 files) | still even (1.2×) `[high]` |
| **Month 2026-03, writing its events** | **1 task, 19.7 s** | stage 16, 5 tasks, 12.7 / 12.7 s; 14.2 s of stage wall | **the single-task write is gone**; day partitions spread it without fix 4 `[high]` |
| **Cache build, first action on the classified events** | not separate (one stage with the sort) | **stage 33, 503 tasks, 0.9 / 107.0 s, 566.8 s wall, 125.3 s of garbage collection** | **new: longest task 119× the median**; trips this ADR's revisit trigger |

About the cache-build stage (`require_known_event_types`, `work/jobs/steps/load_events.py:145`):
- It is the stage that fills the cache of the classified events. That cache does not fit the 2.2 GiB of storage memory, and each rebuild of the series logged 255–261 blocks written to disk instead.
- In rebuild run 2, every cached block of 40 MiB or more belonged to partitions 200–226; the largest was 272.9 MiB (partition 204), against a few MiB for most (from the run's own MemoryStore warnings, `evidence/final_rebuild_history_run2.log`). Why those input splits are large is not known `[guess: the larger raw files of the new platform's busiest months]`.
- **Cost:** at most 107 s of the 566.8 s stage, if that task finished last `[med: an upper bound, from the stage summary only, without per-task timing]`.
- **Not acted on.** The rebuild is about 660 s over its target, and this bound is smaller than that gap. Splitting those reads (Alternative B, a smaller read split size) is the next experiment if the rebuild is tuned again.

### Re-measured after the redesign (final redesign series)

From rebuild run 2 (1,145 s) and month 2026-03 run 2 (282 s) of the final redesign series, at 4 CPU / 6 GB (`evidence/final2_rebuild_history_run2_stages.txt`, `evidence/final2_month_history_2026-03_run2_stages.txt`). Stages of 20 s or more:

| Where | First final series: stage, tasks, median / longest | Redesign: stage, tasks, median / longest | Result |
|---|---|---|---|
| Reading the raw events | 27, 303 tasks, 0.3 / 18.7 s | 30, 689 tasks, 0.2 / 4.8 s | longest read task 18.7 → 4.8 s, from the 16 MB read split (redesign STEP 2's setting; Alternative B, tried) `[high]` |
| Repeat check, counting id hashes | 29 and 30, 20 tasks, 10.9 / 13.8 s and 8.2 / 11.3 s | 32, 20 tasks, 10.2 / 11.9 s | even; counted once instead of twice `[high]` |
| Cache build | 33, 503 tasks, 0.9 / 107.0 s | **gone** | the cache was removed by the redesign (STEP 3); **the trigger that fired is resolved by removal, not by tuning** `[high]` |
| Grouping and writing the events by day | 40, 28 tasks, 39.8 / 49.0 s | 36, 169 tasks, 8.2 / 23.5 s, 377.9 s wall, 0 spill | longest task 2.9× the median but under 30 s, so the trigger does not fire `[high]` |
| Month 2026-03, writing its events | 16, 5 tasks, 12.7 / 12.7 s | 21, 7 tasks, 12.4 / 13.5 s | even `[high]` |

Likely cause of the grouping stage's spread `[med]`: each task holds whole days, assigned by a hash of the date. 730 days over 169 tasks is about 4.3 days a task on average, but a hash gives some tasks more days than others, and days differ in size (December 2025 holds 6.8 M events against about 4.5 M in a typical new-platform month, `evidence/final2_rebuild_history_run2.log`). Per-task rows are not in the stage summary, so this is not confirmed. Its cost is bounded by the longest task, 23.5 s of a 377.9 s stage `[med: an upper bound, from the stage summary]`. The decision below stands: no salting, because no single key is hot.

## Decision

- **Measure unevenness on every timed run**, from the event logs: task median against longest task, per stage. A stage is acted on only when the gap costs measurable time.
- **No salting** (adding a random suffix to a key to split it). There is no hot key to split.
- **Adaptive query execution stays at Spark 4.1.2's default (on)** `[high]`. It merges small shuffle partitions and splits skewed join partitions on its own. The Spark 4.1.2 documentation gives `spark.sql.adaptive.enabled`, `spark.sql.adaptive.coalescePartitions.enabled` and `spark.sql.adaptive.skewJoin.enabled` all the default `true`, and `spark.sql.shuffle.partitions` the default 200 (spark.apache.org/docs/4.1.2/sql-performance-tuning.html). Nothing in our code or configuration sets them: `spark-defaults.conf` leaves performance settings at Spark's defaults on purpose (its lines 5–7), and no job under `work/jobs/` sets an `adaptive`, `shuffle.partitions` or `maxPartitionBytes` value (searched 2026-12-16). The 200 tasks of the shuffle stages match that default.
- **Fix the two measured causes in the tuning work**, one change at a time, each with before and after numbers:
  - **The uneven raw reads** come with fix 3 (list the raw files on the driver). On dev, fix 3 removed two 9,188-task listing jobs (49.0 s and 40.9 s) and the events step fell from 163.9 s to 109.0 s (`runtime_report.md`, fixes 3 and 3b). On the history, the longest read task fell from 37.2 s to 18.7 s (final series).
  - **The single-task month write** was the target of fix 4 (write without a shuffle by month, then compact). Measured on dev, it was slower: the events step went from 111.3 s to 138.6 s, and it was not kept (`runtime_report.md`, fix 4).
  - Since the mid-lab change (ADR-004 amendment), a month of `events` is written as 28–31 day partitions, not one. On the history, the month write went from 1 task of 19.7 s to 5 tasks of 12.7 s (final series) `[high]`.
- **Watch the one place where skew is predictable.** Fix 2 runs the repeat check only on rows whose `event_id` may repeat. Those rows are all from 9–13 February 2026 (F-05), so they could land on few tasks. Measured on the history: 20 tasks, 10.9 s median against 13.8 s longest, so they did not pile up `[high]`.

## Alternatives considered

### Alternative A: salt the keys

- **How it would work:** add a random number 0–N to `event_id` or to the month before the shuffle, aggregate in two passes, then remove the salt.
- **Why it is attractive:** the standard fix for a hot key; it spreads one heavy key over N tasks.
- **Why rejected:** there is no hot key. The keyed stages are within 1.5× of even at both volumes. Salting would add a second shuffle (10.7 GB at 1×, 32.4 GB at 3×: stages 28 and 29) to remove an imbalance of a few seconds.

### Alternative B: more, smaller partitions everywhere

- **How it would work:** raise the shuffle partition count (200) and lower the read split size, so every task is small.
- **Why it is attractive:** smaller tasks hide unevenness, and it is one setting.
- **Why rejected for now:** the measured unevenness is in the raw read, where the split size, not the shuffle count, decides the task size. More shuffle partitions would also mean more, smaller files at write time, against ADR-004. It stays a candidate experiment for the raw read, one change at a time.

- **Amendment (2026-12-18, decision 7.p10, defended in 7.p12):** the shuffle partition count was later set to 64 for every job (`SHUFFLE_PARTITIONS` in `work/jobs/config.py`), the opposite direction. Measured: one month 26 s faster in the A/B (281.5 against 255.5 s) and 19 s faster between series (278 against 259 s); the rebuild not faster (1,217 against 1,240.5 s median, overlapping ranges). The event log shows the price: the events write stage at 64 tasks spilled 5,650 MB to disk and took 428.0 s, against no spill and 377.9 s at 200 (`evidence/final3_rebuild_history_run2_stages.txt`, `evidence/final2_rebuild_history_run2_stages.txt`). Kept, because the month gain is measured twice and the rebuild misses either way. Cost if wrong: about 24–66 s per rebuild. If wrong, the recommendation becomes a setting per scope: 200 for the rebuild, 64 for the month (`runtime_report.md`, "Series final3").

### Alternative C: do nothing

- **How it would work:** accept the current stages.
- **Why it is attractive:** the measured cost is small: the longest read tasks take at most 37.2 + 7.7 = 44.9 s of the 2,044.6 s rebuild (2.2%) `[med: an upper bound, since a long task only costs time if it finishes last]`.
- **Why rejected:** the month write is different. One task holding the stage for 19.7 s is 6.0–6.7% of a 292–326 s month run, on the path to the 3-minute target. It is worth fixing there.

## Consequences

- **What this buys:** effort goes where the time goes. The large costs are the volume of the shuffles and the repeated reads (`runtime_report.md`), not uneven tasks. This ADR keeps skew from being blamed for them.
- **What this costs:** the per-stage check after every timed run. The parser is in `work/jobs/tools/` so others can rerun it; its refactor from the scratch version was proved output-identical (`evidence/phase4_eventlog_parser_refactor_equivalence.txt`).
- **What it costs the client if I am wrong:** if skew grows with volume, for example Black Friday days at 12,000 orders a day, one task could hold a stage. The 3× run argues against that today: the longest write task grew from 43.6 to 45.6 s while the data tripled. The worst case is a slower rebuild, not a wrong number: unevenness changes timing, never results.
- **What would make me revisit this:**
  - a stage where the longest task is more than 3× the median and more than 30 s, in any timed run. **Fired on 2026-12-17** by the cache-build stage (0.9 s median, 107.0 s longest); recorded above. That stage was removed by the redesign the same day, and no stage of the final redesign series fires it;
  - a new export, or the mid-lab change to day partitions, changing how rows spread over tasks.

## What this survives

- **Triple volume:** measured. The keyed stages stay even (1.3–1.5×), and the longest raw-read task stays at about 38 s, so it does not grow with the data `[high]`.
- **The mid-lab change** to day partitions: done (ADR-004 amendment). Category stays a join, not a partition. The day partitions removed the single-task month write (1 task of 19.7 s became 5 tasks of 12.7 s) `[high]`.
- **A rerun:** the untuned figures come from single runs. The final-series figures come from one run each of a 4-run series, whose wall times agree within 31 s for the rebuild and 19 s for the month.
