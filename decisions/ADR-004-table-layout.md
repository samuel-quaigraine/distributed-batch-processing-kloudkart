# ADR-004: Events are partitioned by day and order lines by month, as zstd Parquet with one file per partition

- **Current state (2026-12-18):** `events` by day (730 files, one per day), `order_lines` by month (24 files), zstd Parquet. The day layout costs 2.47 s on a full read and speeds up a promotion's windows (rerun on the final table, 2026-12-18). Compaction works per spec and month (fixed 2026-12-18).
- **Status:** Accepted (approved by the student, 2026-12-16). Confirmed by the Phase 4 layout experiments, which measured file counts, bytes scanned and runtime on four queries (`runtime_report.md`, "Layout experiments"). Amended by the mid-lab change (Phase 5, decisions 5.3 and 5.5): `events` is partitioned by day for new writes. Amended by the redesign (STEP 3, 2026-12-17): `events` is written with `write.distribution-mode=none` and fanout, one file per day without a second shuffle.
- **Date:** 2026-12-16
- **Decision owner:** the data engineer. The student approved `months(order_ts)` (decision 3.9) on 2026-12-15 and the month-scoped overwrite (6.2) on 2026-12-16. The decision numbers refer to `PHASES.md`.

## Context

The brief asks for "the layout of the curated tables (partitioning, file size, compression)" (the lab brief, line 81). Three readers and one job shape it:

- **Adwoa, today:** per-promotion windows of 2 hours (24 hours for Black Friday), compared with the same window on up to 8 earlier weeks (ADR-002). Every query is a time range.
- **Adwoa, after the mid-lab change:** "the last 90 days, by day and by category" (the lab brief, line 30). That is a time range plus a category.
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

**The submitted tables, in short:** `events` by day (730 files, one per day, written without a second shuffle), `order_lines` by month (24 files), both zstd Parquet. The original decision follows, then the two amendments that led to this state.

- **`events`:** `PARTITIONED BY (months(event_ts))`.
- **`order_lines`:** `PARTITIONED BY (months(order_ts))`, on the corrected order time (F-02, decision 3.9).
- **`rejects`:** `PARTITIONED BY (source)`, so each step replaces only its own sources' rejects.
- **The small tables** (`products`, `promotions`, `corrections_applied`, `reconciliation`, `promo_windows`, `promo_performance`, at most 0.9 MB each): not partitioned.
- **Format:** Parquet with zstd, the table default in Iceberg 1.11.0 (`write.parquet.compression-codec = zstd`, checked on `lake.kk.events`).
- **File size:** one file per month after compaction (`maintain_tables.py`, decision 7.1). That is under Iceberg's 512 MB target, which is a ceiling, not a goal.

The month is the unit of everything else: the month reprocess replaces exactly one month per table (6.2), the reconciliation balances per month, and maintenance compacts per partition.

**Amendment, the mid-lab change (Phase 5, 2026-12-16):**
- `events`: `REPLACE PARTITION FIELD months(event_ts) WITH days(event_ts)`. This is metadata only: the files already written keep the month spec, and new writes are by day (5.3). On the history the change rewrote no file: 33 files and the main snapshot were unchanged (`evidence/phase5_history_run.log`, checks A3 and A4).
- The existing two years and the hot 90 days are **not** rewritten for the change, because the measurement shows no gain (alternative A below).
- `order_lines` stays by month (5.2): by day its files would be about 0.16 MB.
- Category stays a join to `products` (alternative C).
- **The final timed rebuilds write every event by day (5.5).** See the next amendment.
- The month is still the unit of the reprocess. A month of `events` is now about 28–31 day partitions, replaced together in one commit, and the other months are untouched (`evidence/phase5_history_run.log`, check R1).

**Amendment, decision 5.5: the final rebuilds ran after the change, so the submitted `events` table is by day (student, 2026-12-16; costed on the final table 2026-12-18):**
- **Why a choice was needed:** a rebuild reads the raw exports and writes every row again, and Iceberg writes new files in the table's current spec. Rebuilding after the change gives day files only; rebuilding before it leaves month files for old data.
- **Decision:** rebuild after the change. The submitted table holds day files only; the move from months stays visible in its spec and snapshot history.
- **Rejected, keep months for the submitted table** (undo the change before the rebuilds): the full read would be about 2–2.5 s faster, but it undoes what the client asked for, and the 90-day query is no faster by month (alternative A below).
- **Rejected, run the timed rebuilds before Phase 5:** Phase 4 tuning was still changing the code then, and rebuilding after Phase 5 without the change would need a second code path that ignores the current spec, kept only for timing.
- **Rejected, rewrite only the hot 90 days by day:** the table would hold two specs for good. Two-spec maintenance was measured on the history at 613.8 s against 213.3 s (now fixed, `runtime_report.md`, "Mid-lab change: maintenance with two partition specs"), and the hot window moves every day, so the rewrite would recur. The 90-day query would not get faster.
- **Measured cost on the final table** (layout queries rerun read-only, 2026-12-18, 4 CPU / 6 GB, warm median of 3, run 2 of 2; `runtime_report.md`, "Layout queries rerun on the final table"): full read 16.86 s against 14.39 s for the month copy (2.47 s; Phase 4 measured 2.05 s). A promotion's windows 0.28 s against 0.46 s. Same answers in every layout.
- **Cost if wrong:** seconds on Module 5B's full read at today's volume, never a different number. If 5B reads the whole history often enough for that to matter, the recommendation becomes months with zstd and compaction, as Phase 4 found; at 3× (day files of about 7.4 MB), partitioning by month and sorting by day inside it is the next option to measure.

**Amendment, the redesign (STEP 3, 2026-12-17):**
- `lake.kk.events` sets `write.distribution-mode = none` and `write.spark.fanout.enabled = true` (`work/jobs/ddl/events_write_layout.sql`, applied on every run; metadata only).
- Why it is safe here: the job's own duplicate check already sends each day's rows to one task (ADR-003, amendment). Iceberg's default would shuffle every row again by day before writing. With `none`, it writes the rows where they are. Fanout lets one task write the several days it holds without sorting them first.
- Result on the history: **730 files for 730 days**, 2.46 MB on average and 6.41 MB at most (`evidence/gate3_files_history.txt`). A rebuild needs no compaction afterwards. A month run writes 31 files for 31 days (`evidence/final2_month_check.log`).
- Cost removed: the second full shuffle of every event. The write shuffle fell from 10,357 MB to 8,917 MB, and the events step from 1,308.2 s to 818.9 s together with the rest of STEP 3 (`runtime_report.md`, redesign section).
- Partitioning, compression and the month as the unit of reprocess are unchanged.

## Alternatives considered

### Alternative A: partition by day

- **How it would work:** `days(event_ts)` and `days(order_ts)`: 730 partitions per table.
- **Why it is attractive:** Adwoa's new "by day" questions read only the days they need, and a 2-hour promotion window reads one partition.
- **Why rejected for the first build, measured in Phase 4** (full history, a copy of `events` by day against the monthly base, same rows; 4 CPU / 6 GB; warm median of 3 runs after 1 cold run; `evidence/phase4_layout_queries_history.{log,json}`):

| Query | By month (base, 33 files) | By day (730 files) |
|---|---|---|
| q1 Adwoa's last 90 days by day and category | 2.55 s; 7 files, 340.6 MB | 2.60 s; 91 files, 294.7 MB |
| q2 one promotion's 9 windows | 0.44 s; 6 files, 340.6 MB | 0.23 s; 9 files, 25.9 MB |
| q3 one month | 0.56 s; 1 file, 102.5 MB | 0.40 s; 31 files, 90.6 MB |
| q4 the full history by month (Module 5B) | 14.22 s | 16.27 s (worst 26.09 s) |

  - **Adwoa's 90-day question gains nothing** (2.55 against 2.60 s). This is why the change does not rewrite the hot 90 days.
  - Narrow windows read 13 times less data, but that saves 0.21 s.
  - The full read is 2.05 s slower and less steady.
  - `order_lines` by day would be about 0.16 MB a file (115.0 MB / 730), so it stays monthly.
- **Taken, for new writes, by the mid-lab change.** Partition evolution (`REPLACE PARTITION FIELD`) applies days to new data without rewriting the two years (Phase 5).

### Alternative B: no partitioning

- **How it would work:** one unpartitioned table per source; Iceberg skips files by their min/max statistics.
- **Why it is attractive:** the fewest files, and the simplest to write.
- **Why rejected:** a month reprocess could no longer replace one month's files in one clean commit. It would rewrite every file that holds rows of the month, which is all of them unless the data happen to be sorted by time. The months-partitioned layout is what makes "without touching the others" provable (`check_month_equals_rebuild.py`: other months' files unchanged in 8 of 8 tests).

### Alternative C: partition by category

- **How it would work:** add a category column, copied from `products` at load, and partition by it.
- **Why it is attractive:** Adwoa's "by category" questions would read one category's files.
- **Why rejected (now):** there is no category column today. Adding one means storing a product attribute on every event, which goes stale if a product changes category. It would also multiply the file count by the number of categories. Category is better served inside each file than as a partition `[guess]`. Decided in Phase 5: category stays a join to `products` (1,200 rows). The 90-day query by day and category, with that join, takes 2.55 s on the history (q1 above).

### Alternative D: Snappy or uncompressed Parquet

- **Why it is attractive:** less CPU spent compressing. The events write, including its shuffle, takes 368 s of the rebuild (`evidence/phase4_why_slow_rebuild_523e3555_stages.txt`).
- **Why rejected, measured in Phase 4:** a snappy copy of `events` is 42% larger (3,155.2 against 2,227.3 MB) and no faster on any query: the 90-day query 2.54 against 2.55 s, and the full read 14.52 against 14.22 s (`evidence/phase4_layout_queries_history.json`). zstd stays.

### Alternative E: never compact (leave the files each write produces)

- **How it would work:** skip `rewrite_data_files` in maintenance.
- **Why it is attractive:** maintenance is cheaper, and nothing is rewritten.
- **Why rejected, measured in Phase 4:** a copy with a ~6.4 MB file target, the state of a table that is never compacted (626 files), was slower on the full read (15.06 against 14.22 s) and on a promotion's windows (0.61 against 0.44 s). It was faster on a single month (0.35 against 0.56 s), because 28 files spread over 4 cores. Compaction stays.

### Alternative F: write without a shuffle, then compact (Phase 4 fix 4)

- **How it would work:** `write.distribution-mode = none` on rows in their read order, then `rewrite_data_files` to bring each partition back to one file.
- **Why it is attractive:** it removes the shuffle before the write, the same saving as the redesign.
- **Why rejected (measured on dev, Phase 4):** the rows were not clustered, so every task wrote a piece of every month: 1,385 small files, then a compaction that re-read every event. The events step went from 111.3 s to 138.6 s (`runtime_report.md`, fix 4). The redesign takes the same setting only because its rows already arrive clustered by day from the duplicate check: one file per day, and nothing to compact.

## Consequences

- **What this buys:**
  - A month reprocess replaces that month's partitions (its day files in `events`, its one file in `order_lines`) in one commit per table and leaves the other 23 months' files untouched: proved 8 of 8 with month partitions (Phase 3) and again with day files (Phase 5, `evidence/phase5_dev_run3.log`).
  - Every time-range query skips the months it doesn't need.
  - Before the change, 48 files held the two large tables, so planning was cheap. By day, `events` alone has about 730.
- **What this costs:**
  - `order_lines` files are small (3.3–7.2 MB), because one month of order lines is small. That is accepted: 24 small files cost little to plan, and coarser partitions would break the month reprocess.
  - Queries by day or by category read a whole month's file and filter inside it.
- **What day partitions cost (the submitted table, decision 5.5):** Module 5B's full read is about 2 s slower (16.27 against 14.22 s in Phase 4; 16.86 against 14.39 s when rerun on the final table, 2026-12-18), and the table has about 730 files instead of 24–33. A promotion's windows get faster (0.23 against 0.44 s; 0.28 against 0.46 s on the final table). Rerun: `runtime_report.md`, "Layout queries rerun on the final table".
- **Maintenance while a table holds two specs (found on the history, fixed 2026-12-18):** on the history, compaction rewrote all 32 month-spec event files into 27, and took 613.8 s instead of 213.3 s. It moved no month to days and changed no row. The cause was one compaction call over several months; `compact()` now runs one call per spec and month, tested first (`runtime_report.md`, "Mid-lab change: maintenance with two partition specs"). After a full rebuild the table has one spec again.
- **What it costs the client if I am wrong:** seconds, not minutes, at today's volume. The worst measured difference between layouts is 2.05 s on a full read. Layout changes only speed, never the numbers: every layout returned identical answers to all four queries.
- **What would make me revisit this:**
  - Adwoa's 90-day queries growing much slower than the measured 2.55–2.60 s.
  - Module 5B's actual read pattern, once known.
  - Volume at 3× pushing a month's events file past the 512 MB target: today's largest is 148.5 MB, so about 446 MB at 3×, which is close.

## What this survives

- **The mid-lab change:** done on the history without rewriting a file. After it, a month run wrote 2026-02 by day (28 files) and left the other 23 months' files untouched. Every month's content and the 90-day answer were unchanged, and maintenance moved no old month to days (`evidence/phase5_history_run.log`, all checks PASS).
- **3× volume:** the month stays the unit of reprocess. An events day file grows from about 2.5 MB to about 7.4 MB on average (3 × today's mean of 2.46 MB, `evidence/gate3_files_history.txt`), and order-line month files from 3.3–7.2 MB to about 10–22 MB, all far under the 512 MB target `[med]`.
- **Maintenance:** compaction brings each partition (a day of events, a month of order lines) back to one file after reprocesses. Measured with month partitions: events 33 → 24 current files (`evidence/phase3_step7_effect.md`).
