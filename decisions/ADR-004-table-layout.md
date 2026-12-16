# ADR-004: The two large tables are partitioned by calendar month of their business time, stored as zstd Parquet, one file per month after compaction

- **Status:** Accepted for the first build (approved by the student, 2026-12-16, on the basis that a measured result may update it). The layout experiments of Phase 4 (file counts, bytes scanned, runtime on Adwoa's queries) are still to run, and will confirm or supersede this ADR.
- **Date:** 2026-12-16
- **Decision owner:** the data engineer. The student approved `months(order_ts)` (decision 3.9) on 2026-12-15 and the month-scoped overwrite (6.2) on 2026-12-16. The decision numbers refer to `PHASES.md`.

## Context

The brief asks for "the layout of the curated tables (partitioning, file size, compression)" (`context/lab_brief.md`, line 81). Three readers and one job shape it:

- **Adwoa, today:** per-promotion windows of 2 hours (24 hours for Black Friday), compared with the same window on up to 8 earlier weeks (ADR-002). Every query is a time range.
- **Adwoa, after the mid-lab change:** "the last 90 days, by day and by category" (`context/lab_brief.md`, line 30). That is a time range plus a category.
- **Module 5B:** "will read what you build" (line 13). The brief does not say how it reads. Unknown `[guess]`: most likely by time range, newest first.
- **The single-month reprocess** must touch one month only and finish in under 3 minutes (line 26).

Volumes, measured on the current tables (`evidence/phase3_layout_state_history.txt`, after the maintenance of `evidence/phase3_step7_effect.md`):

| Table | Rows | Files | File size min / median / max | Total |
|---|---|---|---|---|
| `events` | 107,493,310 | 24 | 70.0 / 96.4 / 148.5 MB | 2,333.1 MB |
| `order_lines` | 5,089,479 | 24 | 3.3 / 4.8 / 7.2 MB | 115.0 MB |
| `rejects` | 650,896 | 4 | 0.0 / 3.1 / 17.3 MB | 23.5 MB |

Neither `events` nor `order_lines` has a category column. Category comes from `products`, joined on `product_id`.

## Decision

- **`events`:** `PARTITIONED BY (months(event_ts))`.
- **`order_lines`:** `PARTITIONED BY (months(order_ts))`, on the corrected order time (F-02, decision 3.9).
- **`rejects`:** `PARTITIONED BY (source)`, so each step replaces only its own sources' rejects.
- **The small tables** (`products`, `promotions`, `corrections_applied`, `reconciliation`, `promo_windows`, `promo_performance`, at most 0.9 MB each): not partitioned.
- **Format:** Parquet with zstd, the table default in Iceberg 1.11.0 (`write.parquet.compression-codec = zstd`, checked on `lake.kk.events`).
- **File size:** one file per month after compaction (`maintain_tables.py`, decision 7.1). That is under Iceberg's 512 MB target, which is a ceiling, not a goal.

The month is the unit of everything else: the month reprocess replaces exactly one partition per table (6.2), the reconciliation balances per month, and maintenance compacts per month.

## Alternatives considered

### Alternative A: partition by day

- **How it would work:** `days(event_ts)` and `days(order_ts)`: 730 partitions per table.
- **Why it is attractive:** Adwoa's new "by day" questions read only the days they need, and a 2-hour promotion window reads one partition.
- **Why rejected (for the two years already built):** the files become tiny.
  - `events`: 2,333.1 MB / 730 ≈ 3.2 MB a day.
  - `order_lines`: 115.0 MB / 730 ≈ 0.16 MB a day.
  - That is 1,460 files where there are now 48, so every query plans 30 times more files.
  - A month reprocess would replace about 30 partitions instead of 1.
  - The saving in data read is small. A 90-day query spans 3 or 4 calendar months, so with months it reads about 4 × 96.4 ≈ 390 MB of events. Reading exactly 90 days would read 90/730 × 2,333.1 ≈ 288 MB, about 100 MB less `[med: derived from the median file, to be measured in Phase 4]`.
- **Kept for later:** the mid-lab change is met by partition evolution (`ADD PARTITION FIELD`), which applies day partitioning to new data only, without rewriting two years (Phase 5).

### Alternative B: no partitioning

- **How it would work:** one unpartitioned table per source; Iceberg skips files by their min/max statistics.
- **Why it is attractive:** the fewest files, and the simplest to write.
- **Why rejected:** a month reprocess could no longer replace one month's files in one clean commit. It would rewrite every file that holds rows of the month, which is all of them unless the data happen to be sorted by time. The months-partitioned layout is what makes "without touching the others" provable (`check_month_equals_rebuild.py`: other months' files unchanged in 8 of 8 tests).

### Alternative C: partition by category

- **How it would work:** add a category column, copied from `products` at load, and partition by it.
- **Why it is attractive:** Adwoa's "by category" questions would read one category's files.
- **Why rejected (now):** there is no category column today. Adding one means storing a product attribute on every event, which goes stale if a product changes category. It would also multiply the file count by the number of categories. Category is better served inside each file (a sort order by category or `product_id`) than as a partition `[guess]`. That is decided in Phase 5, with the mid-lab change, and measured.

### Alternative D: Snappy or uncompressed Parquet

- **Why it is attractive:** less CPU spent compressing. The events write, including its shuffle, takes 368 s of the rebuild (`evidence/phase4_why_slow_rebuild_523e3555_stages.txt`).
- **Why not decided yet:** zstd usually trades some CPU for smaller files `[med]`. Neither side is measured here. It is a Phase 4 layout experiment (bytes on disk, write time, read time). Until then the default is kept.

## Consequences

- **What this buys:**
  - A month is one partition, so a month reprocess replaces it in one commit and leaves the other 23 months' files untouched (proved 8 of 8).
  - Every time-range query skips the months it doesn't need.
  - 48 files hold the two large tables, so planning is cheap.
- **What this costs:**
  - `order_lines` files are small (3.3–7.2 MB), because one month of order lines is small. That is accepted: 24 small files cost little to plan, and coarser partitions would break the month reprocess.
  - Queries by day or by category read a whole month's file and filter inside it.
- **What it costs the client if I am wrong:** Adwoa's 90-day queries read about 390 MB instead of about 288 MB `[med]`. That costs seconds, not minutes, at today's volume, and about three times that at 3× `[guess]`. The figures are wrong, never the numbers: layout changes only speed.
- **What would make me revisit this:**
  - Phase 4 measurements showing that Adwoa's 90-day by-day-and-category queries are slow on this layout.
  - Module 5B's actual read pattern, once known.
  - Volume at 3× pushing a month's events file past the 512 MB target: today's largest is 148.5 MB, so about 446 MB at 3×, which is close.

## What this survives

- **The mid-lab change:** Iceberg partition evolution adds a day field for new data; the two years already written keep their monthly files, and queries span both layouts without a rewrite (Phase 5).
- **3× volume:** the month stays the unit, and files grow from about 96 MB to about 290 MB (median), still under the target `[guess]`.
- **Maintenance:** compaction brings each month back to one file after reprocesses (events: 33 → 24 current files, `evidence/phase3_step7_effect.md`).
