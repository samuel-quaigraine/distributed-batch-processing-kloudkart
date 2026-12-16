# ADR-005: Distributed processing is not needed for Nana's answer at today's volume or at triple it; Spark is kept for the curated history, and the cheaper alternative is one small machine

- **Status:** Accepted (approved by the student, 2026-12-16, on condition that every claim is factual and provable; each figure below names its evidence). Written before tuning: the Spark figures are untuned single runs, the repeats run now and the tuning fixes follow (`PHASES.md`, Phase 4). The verdict is re-checked with the tuned numbers, and this ADR is updated if they change it.
- **Date:** 2026-12-16
- **Decision owner:** the data engineer, for the student's approval. The single-machine competitor was chosen by the student (decisions 4.d1 and 4.d2 in `PHASES.md`).

## Context

The brief asks for "a straight answer on whether Kloud Kart needs distributed processing for this at today's volume and at triple it, and what the cheaper alternative would have been" (`context/lab_brief.md`, line 28), "tested against at least one single-machine alternative you actually ran" (line 81).

"This" is two different jobs, and the answer differs between them:

1. **Nana's answer:** the promotion lift table, from the raw exports, with every correction of `data_findings.md` applied.
2. **The asset:** the curated, corrected, reconciled history in Iceberg that Adwoa queries and Module 5B reads (line 13). The brief requires it to be built by "PySpark batch jobs" (line 79).

Three facts frame the measurements:

- **Our Spark is not a cluster.** It runs in local mode on one machine, 4 CPUs and 6 GB: no master is set in `spark-defaults.conf` or the jobs, so `spark-submit` uses its default `local[*]` (local mode verified in the container on 2026-12-14, `CLAUDE.md`), and the limits are pinned in `docker-compose.yml`. So every Spark figure here is "parallel on one box", not "spread over many machines".
- **Volumes:** about 4,000 orders a day today, 12,000 expected within a year (line 28). The history holds 107,493,310 events and 5,089,479 order lines after cleaning; the 3× copy holds exactly three times that (`evidence/phase4_full_rebuild_3x_run1.log`).
- **The competitors were run, not estimated.** Each one is checked against Spark's own table before its time counts.

### The measurements

| Job | Machine | Today (1×) | Triple (3×) | Same answer as Spark? |
|---|---|---|---|---|
| Adwoa's Pandas script | 2 CPU / 2 GB | killed (out of memory) after 29.0–37.0 s, 3 of 3 runs | not run (fails at 1×) | n/a |
| Our Pandas rewrite, the analyst's logic, no corrections | 2 CPU / 2 GB | 46.3 s median | killed at 2× (54.4 s) | no: different job |
| **DuckDB version 2, every correction (like-for-like)** | **2 CPU / 2 GB** | **221.6 s** median of 3 repeats | **648.6 s**, one run | **yes, 74 of 74, both volumes** |
| Spark, steps up to the same table, untuned | 4 CPU / 6 GB | 1,620.8 s | 4,811.2 s | reference |
| Spark, whole rebuild (adds the curated tables and the full reconciliation), untuned | 4 CPU / 6 GB | 2,044.6 s | 5,796 s | reference |

Sources: `runtime_report.md` (Results; DuckDB section), `evidence/measurements.csv`, `evidence/phase4_duckdb_v2_laptop_history_equals_spark.txt`, `evidence/phase4_duckdb_v2_laptop_scale_3.0x_equals_spark.txt`, `CLAIMS.md`. The Spark step sums are the step lines of `evidence/phase3_full_rebuild_history_run1.log` and `evidence/phase4_full_rebuild_3x_run1.log`: events + order lines + corrections + promotion lift.

DuckDB version 1, which checked repeats across the whole history at once, ran out of memory at 3× after 121.5 s (`evidence/phase4_duckdb_scale_3.0x_r1.log`). Version 2 checks one month at a time, with the same result (decision 4.d2).

## Decision

- **Nana's answer does not need distributed processing, today or at triple volume** `[high]`. One machine with 2 CPUs and 2 GB, the size of Adwoa's laptop, produces the identical promotion table in 3.7 minutes today and 10.8 minutes at triple volume, provided the job is written to work through the data in month-sized pieces.
- **The cheaper alternative is that single machine**, running DuckDB 2.0.1 (a free, single-process database) on the raw exports, about 330 lines of SQL and Python (`work/jobs/baseline_duckdb.py`, `work/jobs/duckdb_events.py`).
- **Spark and Iceberg stay for the curated history** `[med]`, because the brief requires that asset and its properties: corrections with an audit trail, snapshots and rollback, one month reprocessed without touching the others, schema and partition changes without a rewrite, and a table Module 5B can read. DuckDB, as run here, keeps none of that; it computes an answer and stops.
- **We say plainly that this is a choice of tool, not a need for distribution.** Our Spark is itself one machine.

## Alternatives considered

### Alternative A: distributed processing is needed (a Spark cluster)

- **How it would work:** run the same PySpark jobs on several machines, so each one holds part of the 107.5 million events (322.5 million at triple).
- **Why it is attractive:** it scales past any single machine; our code would run unchanged.
- **Why rejected:** the measurements do not support it. The data fit on one small machine at triple volume, and untuned Spark on 4 CPUs was 7.3× slower than DuckDB on 2 CPUs to reach the same table today (1,620.8 s against 221.6 s), and 7.4× at triple (4,811.2 s against 648.6 s). More machines would add network shuffles to a job whose slowest step is already a shuffle (`runtime_report.md`, "Why the Spark build is slow").

### Alternative B: one machine for everything, the curated history included

- **How it would work:** DuckDB builds the cleaned tables too, as Parquet files, and Adwoa queries them with DuckDB.
- **Why it is attractive:** the cheapest and fastest option on the numbers above.
- **Why rejected:** not measured. DuckDB here wrote no curated tables, so its time to build them, with corrections, reconciliation and month-by-month rewrites, is unknown `[guess]`. It would also lose the Iceberg properties the brief requires (audit trail, rollback, partition evolution) unless DuckDB's own Iceberg support covers them, which we have not checked. Rule 5 of `CLAUDE.md` and line 79 of the brief require Iceberg tables built by PySpark.

### Alternative C: Adwoa's Pandas script, or our Pandas rewrite

- **How it would work:** keep Pandas on the laptop.
- **Why it is attractive:** nothing new to learn or install.
- **Why rejected:** the script is killed on today's history (3 of 3 runs). The rewrite survives today only because it skips the corrections, and it is killed at 2×.

## Consequences

- **What this buys:** an honest answer for Nana. The promotion question does not need a distributed system, so the budget decision does not depend on one. Kloud Kart keeps one corrected, auditable history for Adwoa and Module 5B.
- **What this costs:** Spark is the slower engine for this volume. Untuned, it misses the 20-minute rebuild target (34 min 4.6 s) and the 3-minute month target (292–326 s). The tuning work of Phase 4 exists to close that gap; it is effort spent on a tool chosen for the asset, not for the volume.
- **What it costs the client if I am wrong:**
  - If volume grows far faster than triple, the single-machine answer stops fitting. At its measured rate (221.6 s for today, 648.6 s for triple, 2.93×), it would pass 20 minutes at about 5.4 times today's volume, about 21,600 orders a day `[med: a straight-line projection from two points]`. The PySpark jobs already exist, so moving that answer to Spark costs no rewrite.
  - If Spark could not be made fast enough after tuning, the curated history would miss its targets. Then the recommendation becomes: compute Nana's answer on the single machine, and rebuild the curated history less often.
- **What would make me revisit this:**
  - the tuned Spark numbers (Phase 4 item 6);
  - the three DuckDB 3× repeats, running now, if they differ widely from 648.6 s;
  - a volume forecast above 5× today's;
  - Module 5B needing a dataset that does not fit one machine.

## What this survives

- **Triple volume:** measured, not projected. Both engines produce the same table at 3×, with DuckDB's memory at 1,765 of 2,048 MiB.
- **A rerun:** the DuckDB 1× figure is a median of three repeats after a first run. The 3× figure is one run; its three repeats run now.
- **A failed run:** DuckDB writes its table only at the end, so a failure leaves no partial answer. Spark's failure handling is in `runbooks/recovery.md`.
- **Not tested:** a real cluster. The claim that more machines would not help is reasoned from the shuffle evidence, not measured `[med]`.
