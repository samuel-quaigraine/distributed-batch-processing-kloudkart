# ADR-005: One small machine is enough for Nana's answer, today and at triple; Spark is kept for the curated history

- **Current state (2026-12-18):** Unchanged. One 2 CPU / 2 GB machine produces the identical promotion table in 3.7 minutes today and 13.6 at triple. Spark and Iceberg are kept for the curated history, not because the answer needs distribution. "A cluster would not help" is reasoned from the measured shuffle and single-machine figures; no cluster was run.
- **Status:** Accepted (approved by the student, 2026-12-16, on condition that every claim is factual and provable; each figure below names its evidence). Written before tuning; re-checked on 2026-12-17 with the tuned Spark numbers (final timed series, 1 first + 3 repeats) and the DuckDB 3× repeats. **The verdict is unchanged.** The flip point moved from about 5.4× to about 4.3× today's volume, still above triple. Re-checked again after the redesign (final redesign series, 1 first + 2 repeats): Spark reaches the same table in 1,053.2 s, 4.8× DuckDB's 221.6 s; verdict and flip point unchanged.
- **Date:** 2026-12-16
- **Decision owner:** the data engineer, for the student's approval. The single-machine competitor was chosen by the student (decisions 4.d1 and 4.d2 in `PHASES.md`).

## Context

The brief asks for "a straight answer on whether Kloud Kart needs distributed processing for this at today's volume and at triple it, and what the cheaper alternative would have been" (the lab brief, line 28), "tested against at least one single-machine alternative you actually ran" (line 81).

"This" is two different jobs, and the answer differs between them:

1. **Nana's answer:** the promotion lift table, from the raw exports, with every correction of `data_findings.md` applied.
2. **The asset:** the curated, corrected, reconciled history in Iceberg that Adwoa queries and Module 5B reads (line 13). The brief requires it to be built by "PySpark batch jobs" (line 79).

Three facts frame the measurements:

- **Our Spark is not a cluster.** It runs in local mode on one machine, 4 CPUs and 6 GB: no master is set in `spark-defaults.conf` or the jobs, so `spark-submit` uses its default `local[*]` (local mode verified in the container on 2026-12-14, project instructions), and the limits are pinned in `docker-compose.yml`. So every Spark figure here is "parallel on one box", not "spread over many machines".
- **Volumes:** about 4,000 orders a day today, 12,000 expected within a year (line 28). The history holds 107,493,310 events and 5,089,479 order lines after cleaning; the 3× copy holds exactly three times that (`evidence/phase4_full_rebuild_3x_run1.log`).
- **The competitors were run, not estimated.** Each one is checked against Spark's own table before its time counts.

### The measurements

| Job | Machine | Today (1×) | Triple (3×) | Same answer as Spark? |
|---|---|---|---|---|
| Adwoa's Pandas script | 2 CPU / 2 GB | killed (out of memory) after 29.0–37.0 s, 3 of 3 runs | not run (fails at 1×) | n/a |
| Our Pandas rewrite, the analyst's logic, no corrections | 2 CPU / 2 GB | 46.3 s median | killed at 2× (54.4 s) | no: different job |
| **DuckDB version 2, every correction (like-for-like)** | **2 CPU / 2 GB** | **221.6 s** median of 3 repeats | **818.3 s** median of 3 repeats (first run 648.6 s) | **yes, 74 of 74, both volumes** |
| Spark, steps up to the same table, untuned | 4 CPU / 6 GB | 1,620.8 s | 4,811.2 s | reference |
| Spark, whole rebuild (adds the curated tables and the full reconciliation), untuned | 4 CPU / 6 GB | 2,044.6 s | 5,796 s | reference |
| Spark, steps up to the same table, tuned (final series) | 4 CPU / 6 GB | 1,530.0 s median of 4 | not run | reference |
| Spark, whole rebuild, tuned (final series) | 4 CPU / 6 GB | 1,862.5 s median of 4 | not run | reference |
| Spark, steps up to the same table, after the redesign (final redesign series) | 4 CPU / 6 GB | 1,053.2 s median of 3 | not run | reference |
| Spark, whole rebuild, after the redesign (final redesign series) | 4 CPU / 6 GB | 1,217 s median of 3 | not run | reference |
| Spark, whole rebuild, submitted code with 64 shuffle partitions (series final3) | 4 CPU / 6 GB | 1,240.5 s median of 4 | not run | same verdict |

Sources: `runtime_report.md` (Results; DuckDB section), `evidence/measurements.csv`, `evidence/phase4_duckdb_v2_laptop_history_equals_spark.txt`, `evidence/phase4_duckdb_v2_laptop_scale_3.0x_equals_spark.txt`, `CLAIMS.md`. The Spark step sums are the step lines of `evidence/phase3_full_rebuild_history_run1.log` and `evidence/phase4_full_rebuild_3x_run1.log`: events + order lines + corrections + promotion lift. The tuned rows come from `evidence/final_rebuild_history_run1.log`, `evidence/final_rebuild_history_run2.log`, `evidence/final_rebuild_history_run3.log`, `evidence/final_rebuild_history_run4.log`: the same four steps sum to 1,530.9, 1,536.3, 1,529.0 and 1,507.3 s, median 1,530.0 s (`runtime_report.md`, "Final timed series"). The redesign rows come from `evidence/final2_rebuild_history_run1.log`, `evidence/final2_rebuild_history_run2.log`, `evidence/final2_rebuild_history_run3.log`: the same four steps sum to 1,053.2, 995.6 and 1,086.7 s, median 1,053.2 s (`runtime_report.md`, "Redesign of the events step"). The DuckDB 3× repeats are 818.3, 736.7 and 958.5 s (`evidence/phase4_duckdb_scale_3.0x_r3.log`, `evidence/phase4_duckdb_scale_3.0x_r4.log`, `evidence/phase4_duckdb_scale_3.0x_r5.log`).

DuckDB version 1, which checked repeats across the whole history at once, ran out of memory at 3× after 121.5 s (`evidence/phase4_duckdb_scale_3.0x_r1.log`). Version 2 checks one month at a time, with the same result (decision 4.d2).

## Decision

- **Nana's answer does not need distributed processing, today or at triple volume** `[high]`. One machine with 2 CPUs and 2 GB, the size of Adwoa's laptop, produces the identical promotion table in 3.7 minutes today and 13.6 minutes at triple volume (medians of 3 repeats; the 3× runs took 10.8–16.0 minutes), provided the job is written to work through the data in month-sized pieces.
- **The cheaper alternative is that single machine**, running DuckDB 2.0.1 (a free, single-process database) on the raw exports, about 330 lines of SQL and Python (`work/jobs/baseline_duckdb.py`, `work/jobs/duckdb_events.py`).
- **Spark and Iceberg stay for the curated history** `[med]`, because the brief requires that asset and its properties: corrections with an audit trail, snapshots and rollback, one month reprocessed without touching the others, schema and partition changes without a rewrite, and a table Module 5B can read. DuckDB, as run here, keeps none of that; it computes an answer and stops.
- **We say plainly that this is a choice of tool, not a need for distribution.** Our Spark is itself one machine.

## Alternatives considered

### Alternative A: distributed processing is needed (a Spark cluster)

- **How it would work:** run the same PySpark jobs on several machines, so each one holds part of the 107.5 million events (322.5 million at triple).
- **Why it is attractive:** it scales past any single machine; our code would run unchanged.
- **Why rejected:** the measurements do not support it. The data fit on one small machine at triple volume, and untuned Spark on 4 CPUs was 7.3× slower than DuckDB on 2 CPUs to reach the same table today (1,620.8 s against 221.6 s), and 5.9× at triple (4,811.2 s against 818.3 s). Tuned, Spark is still 6.9× slower today (1,530.0 s against 221.6 s); after the redesign, 4.8× slower (1,053.2 s against 221.6 s). More machines would add network shuffles to a job whose slowest step is already a shuffle (`runtime_report.md`, "Why the Spark build is slow").

### Alternative B: one machine for everything, the curated history included

- **How it would work:** DuckDB builds the cleaned tables too, as Parquet files, and Adwoa queries them with DuckDB.
- **Why it is attractive:** the cheapest and fastest option on the numbers above.
- **Why rejected:** not measured. DuckDB here wrote no curated tables, so its time to build them, with corrections, reconciliation and month-by-month rewrites, is unknown `[guess]`. It would also lose the Iceberg properties the brief requires (audit trail, rollback, partition evolution) unless DuckDB's own Iceberg support covers them, which we have not checked. Rule 5 of the lab's hard rules and line 79 of the brief require Iceberg tables built by PySpark.

### Alternative C: Adwoa's Pandas script, or our Pandas rewrite

- **How it would work:** keep Pandas on the laptop.
- **Why it is attractive:** nothing new to learn or install.
- **Why rejected:** the script is killed on today's history (3 of 3 runs). The rewrite survives today only because it skips the corrections, and it is killed at 2×.

## Consequences

- **What this buys:** an honest answer for Nana. The promotion question does not need a distributed system, so the budget decision does not depend on one. Kloud Kart keeps one corrected, auditable history for Adwoa and Module 5B.
- **What this costs:** Spark is the slower engine for this volume. Untuned, it missed the 20-minute rebuild target (34 min 4.6 s) and the 3-minute month target (292–326 s). Tuned, it still missed both: a median 1,862.5 s rebuild and a median 294 s month, at 4 CPU / 6 GB (`runtime_report.md`, "Final timed series"). After the redesign it misses both by less: a median 1,217 s rebuild, 17 s over the 1,200 s target, and a median 278 s month, at 4 CPU / 6 GB (`runtime_report.md`, "Redesign of the events step"). The submitted code with 64 shuffle partitions (series final3): 1,240.5 s and 259 s. The gap and what would close it: [runtime_report.md, "Gap to the targets, and what would close it"](../runtime_report.md#gap-to-the-targets-and-what-would-close-it); this ADR's verdict does not depend on it. That is effort spent on a tool chosen for the asset, not for the volume.
- **What it costs the client if I am wrong:**
  - If volume grows far faster than triple, the single-machine answer stops fitting. On a straight line through its two repeat medians (221.6 s today, 818.3 s at triple, so about 298 s per extra 1× of volume), it would pass 20 minutes at about 4.3 times today's volume, about 17,100 orders a day `[med: a straight-line projection from two points]`. Memory may give out first `[med]`: the 3× runs peaked at 1,765–1,791 of 2,048 MiB. Before the repeats, this ADR said about 5.4× (1,200 / 221.6 s, assuming time grows in proportion to volume); the repeats show it grows faster than that. The PySpark jobs already exist, so moving that answer to Spark costs no rewrite.
  - If Spark could not be made fast enough after tuning, the curated history would miss its targets. Then the recommendation becomes: compute Nana's answer on the single machine, and rebuild the curated history less often.
- **What would make me revisit this:**
  - a volume forecast above 4× today's;
  - Module 5B needing a dataset that does not fit one machine.

## What this survives

- **Triple volume:** measured, not projected. Both engines produce the same table at 3×, with DuckDB's memory at 1,765 of 2,048 MiB.
- **A rerun:** the DuckDB 1× figure is a median of three repeats after a first run. The 3× figure is also a median of three repeats (818.3 s) after a first run (648.6 s).
- **A failed run:** DuckDB writes its table only at the end, so a failure leaves no partial answer. Spark's failure handling is in `runbooks/recovery.md`.
- **Not tested:** a real cluster. The claim that more machines would not help is reasoned from the shuffle evidence, not measured `[med]`.
