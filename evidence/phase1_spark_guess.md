# Does this job need Spark? (the Phase 1 guess)

**Dated 2026-12-15.** Written at the end of Phase 1, before any Phase 2 measurement. It is drafted with Claude at the student's request. Do not edit it after this date: Phase 7 compares it with the measured verdict.

**What it rests on (Phase 1 facts):** the raw history is 2.16 GB of Parquet in 9,255 files, holding 107.5 million events and 5.3 million order lines (`evidence/phase0_generate_history.txt`, `data_findings.md`). Orders are expected to triple, to about 12,000 a day.

## The guess `[guess]`

1. Adwoa's Pandas script will run out of memory in the 2 CPU / 2 GB container on the full history. It loads all 107.5 million events into memory at once, and they need several times 2 GB. `runtime_report.md` and `evidence/measurements.csv` will show where it dies and the largest `--scale` it survives.
2. A single-machine engine that reads Parquet column by column, such as DuckDB or Polars, will produce the same promotion table on one machine in minutes, today and at triple volume. If so, the "is distributed justified" ADR will conclude that a cluster is not justified by data volume.
3. Spark on one machine is still the right tool for the curated Iceberg history, because of the table work the brief requires: corrections with before/after time travel, partition and schema changes without a rewrite, and a single-month reprocess. The memo to Nana will most likely say that a capable single machine is enough and a rented cluster is not.

## What would prove it wrong

- The single-machine alternative fails, or misses the 20-minute rebuild target, at triple volume: then guesses 2 and 3 flip towards distributed processing.
- Pandas survives the full history in 2 GB: then guess 1 is wrong, and the baseline needs a larger scale to fail.
