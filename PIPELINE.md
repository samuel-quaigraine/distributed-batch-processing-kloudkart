# How the Kloud Kart pipeline works

This page explains the pipeline from the raw exports to the promotion answer.
It covers each step, what it reads and writes, the rules it applies and how to run it.
The rules quoted here are the ones in the code; each section names the module that holds them.
A short module name such as `steps/load_events.py` is relative to [work/jobs/](work/jobs/); a `check_*.py` name is in [work/tests/](work/tests/); a numbered `.sh` name is in [work/run/](work/run/).
Decisions are explained in [decisions/](decisions/), and timings in [runtime_report.md](runtime_report.md).

## The flow in one picture

```text
 generate_history.py  ──►  raw exports (Docker volume kk-data, read only)
                               │
                               ▼
  1  schema gate ─── any file off its contract: stop, nothing written
                               │
  1b source files ── a stable number for every checked file
                               │
  2  reference ───── products, promotions
  3  events ──────── both clickstream platforms, de-duplicated
  4  order lines ─── both export contracts, re-exports resolved, order time corrected
  5  corrections ─── tag before_corrections, then one MERGE of Finance's list
                               │
  6  reconcile ───── raw = curated + rejected, per source and unit; any gap: the run fails
                               │
  7  promotion lift ─ promo_windows, promo_performance
                               │
     improvement ─── promo_net_effect (separate job)
     maintenance ─── compaction, snapshot expiry, orphan removal (separate job)
```

Steps 1 to 7 are one job, `work/jobs/build_history.py`.
In a full build, step 3 runs before step 2: events load first, so a run killed during the events write leaves products and promotions untouched (drill 1 follow-up). Order lines need the promotions, so step 2 still comes before step 4.
Every step logs its start, end, rows and duration through `work/jobs/common/logs.py`.

## Datasets and namespaces

| `--dataset` | Raw exports in the container | Iceberg namespace | What it is |
|---|---|---|---|
| `dev` | `/home/jovyan/data/dev` | `lake.kk_dev` | the generator at `--scale 0.02`, for development |
| `history` | `/home/jovyan/data/history` | `lake.kk` | the full two years, 2024-10-01 to 2026-09-30 inclusive |
| `scale_3.0x` | `/home/jovyan/data/scale_3.0x` | `lake.kk_3x` | the history tripled by `work/jobs/tools/replicate_history.py`, for the growth test |

The mapping is `config.NAMESPACES` in `work/jobs/config.py`.

## The raw exports

| Source | Path in the container (history copy; dev is `/home/jovyan/data/dev`) | Contract in `work/jobs/schemas.py` |
|---|---|---|
| Clickstream, old platform (to 2025-07-12) | `/home/jovyan/data/history/clickstream/year=*/month=*/` | `CLICKSTREAM_OLD` |
| Clickstream, new platform (from 2025-07-13) | `/home/jovyan/data/history/clickstream/ingest_date=*/` | `CLICKSTREAM_NEW` |
| Order lines, exports up to 2025-07-02 | `/home/jovyan/data/history/orders/export_date=*/` | `ORDERS_V1` (customer_id BIGINT) |
| Order lines, exports from 2025-08-02 | `/home/jovyan/data/history/orders/export_date=*/` | `ORDERS_V2` (customer_id STRING) |
| Product catalogue | `/home/jovyan/data/history/reference/products.parquet` | `PRODUCTS` |
| Promotion calendar | `/home/jovyan/data/history/reference/promotions.csv` | `PROMOTIONS_COLUMNS` |
| Finance's correction list | `/home/jovyan/data/history/corrections/finance_corrections.csv` | `CORRECTIONS_COLUMNS` |

The raw exports are evidence.
No step changes, moves or deletes them.
What is wrong with them, ranked by danger, is in [data_findings.md](data_findings.md) (F-01 to F-10).

## The full rebuild, step by step

### 1. Schema gate (`work/jobs/schema_gate.py`)

- Every file must match exactly one contract: a path pattern plus an explicit schema.
- Parquet is checked from the file footer (names and types). CSV is checked from its header line.
- A file that matches no contract stops the whole run before a single row is written. The error names the file, the contract, and the missing and unexpected columns.
- Hidden paths, such as `.ipynb_checkpoints`, are skipped and listed, never read.
- The gate also counts the rows of every file. Step 6 checks the rows read against these counts.
- Output: `work/reports/schema_gate_<dataset>.json` when it passes. When it fails, `work/reports/schema_gate_<dataset>_failed.json` lists every problem and the files that did pass; the last good report is left as it was.

Drill 2 tested this rule with a renamed discount column. The run stopped 2.7 s after start, and nothing was written ([post-mortem](postmortems/2026-12-18-drill2-changed-column.md)).

### 1b. Source files (`steps/source_files.py`)

- Every checked file gets a `file_id` in `source_files`, assigned once and never renumbered.
- Each raw row is then known by numbers only: `file_id`, `row_index` and `raw_key`.
- The steps read exactly the files the gate checked, never a folder listing. A file dropped in after the gate is never read unchecked.

### 2. Reference (`steps/load_reference.py`)

- `products`: `product_id` must be present and unique, or the run stops.
- `promotions`: read as text first, so a bad value is seen rather than turned into NULL. A row whose code, category, discount or window does not parse is rejected with its reason.
- Both are replaced whole on every run.

### 3. Events (`steps/load_events.py`, `steps/dedupe_events.py`, `steps/row_identity.py`)

- Both platforms become one shape: one event vocabulary, prices in pesewas, `customer_id` as text, old timestamps read as UTC (ASSUMPTIONS A7).
- An event name outside its platform's map stops the run before any write.
- Each raw row gets exactly one outcome, the first that applies:
  1. `INVALID_VALUE`: `event_id` or `event_ts` is NULL.
  2. `DUPLICATE_EVENT`: a later copy of an `event_id` (F-05). The first delivered copy is kept.
  3. `OUT_OF_HISTORY`: `event_ts` outside 2024-10-01 to 2026-10-01, end exclusive (F-08).
  4. Kept, and written to `events`.
- De-duplication and the write share one shuffle by day, with nothing cached.
- `events` is partitioned by day ([ADR-004](decisions/ADR-004-table-layout.md)).

### 4. Order lines (`steps/load_order_lines.py`)

- Each export is read with its own contract's schema.
- `order_ts` is corrected from the order's earliest purchase event (F-02). The delivered value stays in `order_ts_raw`. `order_ts_rule` names the rule applied:
  - `PURCHASE_EVENT`: the raw time is within 2 min of the event.
  - `ORDER_TS_APP_PLUS_1H`: an app order with the raw time 60 ± 2 min after the event, between 2025-03-01 and 2026-05-01.
  - `ORDER_TS_FALLBACK_RANGE`: no purchase event; an app order in that range, so the raw time less 1 h.
  - `ORDER_TS_RAW_NO_EVENT`: no purchase event otherwise; the raw time kept.
- A line with a purchase event that fits neither of the first two rules stops the run.
- Each raw row gets exactly one outcome, the first that applies:
  1. `INVALID_VALUE`: `order_id`, `line_no`, `order_ts` or `exported_at` is NULL.
  2. `REEXPORT_DUPLICATE`: an older copy of the same `(order_id, line_no)` (F-01). The latest export wins. Two copies with the same `exported_at` stop the run.
  3. `OUT_OF_HISTORY`: the corrected `order_ts` is outside the history.
  4. Kept, and written to `order_lines`.
- A promotion code that is not in the calendar stops the run. The known non-promotion codes, such as `FREEGIFT`, are the exception.
- Money stays as delivered, in `DECIMAL(12,2)` cedis. Every status is kept. Net revenue is not stored; it is computed by the rule in [ADR-001](decisions/ADR-001-net-revenue-definition.md).
- `order_lines` is partitioned by month.

### 5. Finance's corrections (`steps/apply_corrections.py`)

- It runs straight after step 4, in the same run.
- The uncorrected snapshot is tagged `before_corrections`. A tag survives snapshot expiry, so the state before the corrections can always be queried.
- Each correction gets exactly one outcome, the first that applies: `INVALID_VALUE`, `NO_MATCHING_LINE`, `INVALID_VALUE` (discount above the line value), `NO_CHANGE`, `REPEATED_CORRECTION`, or applied.
- The applied ones go in one MERGE on `(order_id, line_no)`. It sets only `discount_ghs` and `correction_reason`, which holds Finance's reason text.
- Every applied correction is listed in `corrections_applied`, with the discount before and after.
- The result is verified line by line by time travel, comparing the tagged snapshot with the corrected one.
- Rules and alternatives: [ADR-003](decisions/ADR-003-duplicates-and-corrections.md).

### 6. Reconciliation (`steps/reconcile.py`, `steps/reconcile_events.py`, `steps/file_fingerprints.py`)

Three checks.
Each one fails the run if it does not hold, after its result is recorded in `reconciliation`:

1. **Gate total:** rows read per source equal the rows the gate counted.
2. **Balance:** raw rows equal curated rows plus rejected rows, per source and unit. The unit is the month for events and the export file for order lines.
3. **Row identity:** every raw row lands exactly once, in the curated table or in `rejects`.
   - For events, each file is checked by a fingerprint of its row positions: count, sum, sum of squares, minimum and maximum. The raw side comes from the gate's row count alone, so the raw data is not read again.
   - The exact row-by-row join runs only for a file that does not balance, or for every file with `--deep-reconcile`.

The page of the result is [reports/reconcile_report.html](reports/reconcile_report.html), built by `work/jobs/reconcile_report.py`.

### 7. Promotion lift (`steps/promo_windows.py`, `steps/promo_performance.py`)

This step runs only after the reconciliation passes, so no lift is published from unbalanced tables.

**Comparison windows** ([ADR-002](decisions/ADR-002-promotion-baseline.md)):

- The candidates are the same clock window on the same weekday, 1 to 8 weeks earlier.
- A candidate day is skipped with the first reason that applies:
  - `BEFORE_HISTORY`: before the first day with data.
  - `LOW_TRAFFIC`: under half the median of the 15 days centred on it. This rule found the platform outage of 2025-07-12 and 13.
  - `OTHER_PROMOTION`: any promotion runs that day.
  - `BLACK_FRIDAY_WEEK`: from the Monday before a whole-day promotion to the Monday after.
- The 4 most recent clean windows are used; older clean ones are `NOT_NEEDED`.

**Measures** ([ADR-001](decisions/ADR-001-net-revenue-definition.md)):

- Inside the window, in the promotion's category: views, cart adds and purchases (from events), plus orders, discount and net revenue (from order lines).
- Net revenue counts delivered and pending lines, not cancelled or returned ones.
- The comparison value is the median over the windows used. The lift is the window value minus that median.
- A promotion with no comparison window gets a NULL lift.
- Both inputs are read at one snapshot each, and the snapshot ids are stored in the table.

## After the rebuild

### The improvement: does the gain survive the days around the sale? (`work/jobs/build_promo_net_effect.py`)

- It widens each window to 5 days: the day before, the sale day, and the 3 days after.
- It does the same for each comparison window.
- `span_status` is `OK`, `OTHER_PROMOTION_NEAR` or `NO_COMPARISON`. Lifts, the share of the gain kept and the break-even margin are filled for `OK` only.
- The break-even margin assumes cost is a fixed share of list price (ASSUMPTIONS A12).
- `--dry-run` computes and checks without writing.
- Details: [improvement.md](improvement.md).

### Maintenance (`work/jobs/maintain_tables.py`)

Per table, in order:

1. `rewrite_data_files` compacts small files.
2. `rewrite_manifests` merges small manifests.
3. `expire_snapshots` keeps the last 5 snapshots of `main`, plus every tagged snapshot.
4. `remove_orphan_files` deletes files that no snapshot references and that are older than 24 hours. Iceberg refuses a shorter age.

Rows and a hash of every column are compared before and after, for the current table and for every tag.
Any difference fails the run.
`--dry-run` lists the candidates and changes nothing.

## One month on its own (`build_history.py --month YYYY-MM`, `work/jobs/month_reprocess.py`)

- It runs after a full build has created the tables.
- The gate checks only the month's read set (`steps/month_scope.py`):
  - old clickstream: the month's folder and the next one;
  - new clickstream: the month's days plus 7 days of late arrivals;
  - every order export, filtered on the raw order time to the lines whose corrected time can fall in the month.
- A month run that would leave fewer rows than the month already has stops before writing.
- The month's events, order lines and corrections are replaced. Each partitioned table changes only that month.
- The month is reconciled on its own (`steps/reconcile_month.py`).
- The promotion tables are rebuilt whole.
- `work/tests/check_month_equals_rebuild.py` proves two things: the month equals a full rebuild, and no other month's files are rewritten.

## The mid-lab change (`steps/change_request.py`)

Both changes alter table metadata only, and each is safe to repeat:

- `events`: `REPLACE PARTITION FIELD months(event_ts) WITH days(event_ts)`. Files written before the change keep the month layout until something rewrites them. The final full rebuilds wrote every day under the new spec (decision 5.5), so the submitted table holds day files only.
- `order_lines`: `ADD COLUMNS correction_reason`, with its comment and no backfill.

## Tables in `lake.kk`

Every table and column has a `COMMENT`, readable with `DESCRIBE TABLE EXTENDED`.
The DDL is in `work/jobs/ddl/`.

| Table | Written by | Holds |
|---|---|---|
| `source_files` | step 1b | every checked file, its `file_id` and its row count |
| `products` | step 2 | the product catalogue |
| `promotions` | step 2 | the promotion calendar |
| `events` | step 3 | clickstream events, one row per event |
| `order_lines` | steps 4, 5 | order lines, one row per line, corrected |
| `corrections_applied` | step 5 | each applied correction, with the discount before and after |
| `rejects` | steps 2 to 5 | every raw row not kept, with its source, reason and detail |
| `reconciliation` | step 6 | every run's balance per source and unit |
| `promo_windows` | step 7 | each promotion's own window and its candidate windows, used or skipped with a reason |
| `promo_performance` | step 7 | one row per promotion: measures, comparison medians and lift |
| `promo_net_effect` | improvement | one row per promotion: the 5-day view |

## Guarantees and how they are proved

| Guarantee | How |
|---|---|
| Nothing is read with the wrong meaning | the schema gate; drill 2 |
| Every raw row is accounted for | step 6, after every full or month run |
| A killed write leaves no half-written table | Iceberg commits are atomic; drill 1 ([post-mortem](postmortems/2026-12-18-drill1-killed-events-write.md)) |
| Rerunning gives the same tables | every step replaces what it owns; `work/tests/check_golden.py` compares content fingerprints |
| A month run touches no other month | `work/tests/check_month_equals_rebuild.py` |
| Maintenance never changes data | the before and after hashes in `maintain_tables.py` |
| The state before the corrections stays readable | the `before_corrections` tag |

## Running it

Every stage has a script in `work/run/`.
Run them from Git Bash on the host.
Each script prints its usage in its header.
Every script that submits a Spark job or a timed run refuses to start while a Spark job is running; `00_start.sh` and `01_generate.sh` do not check.
Spark output goes to `work/logs/run_<stage>_<UTC time>.log`.

| Script | What it does | Writes the lake? |
|---|---|---|
| `00_start.sh` | start the containers; check CPUs, memory and the Iceberg setup | no |
| `01_generate.sh dev\|history` | generate the raw exports | no (writes `kk-data`) |
| `02_profile.sh <ds>` | profile the raw exports; for the history, render the profile page | no |
| `03_baseline_pandas.sh <ds> <scale> <first\|repeat> <n>` | time the analyst's script on 2 CPU / 2 GB | no |
| `04_build_history.sh <ds> [--deep-reconcile]` | the full rebuild, steps 1 to 7 | **yes** |
| `05_reconcile_report.sh <ds> <build log>` | the reconciliation page | no |
| `06_month.sh <ds> <YYYY-MM>` | reprocess one month | **yes** |
| `07_promo_tables.sh <ds> [--dry-run]` | rebuild the promotion tables and the improvement | **yes**, unless `--dry-run` |
| `08_maintain.sh <ds> [--dry-run]` | maintenance | **yes**, unless `--dry-run` |
| `09_alternative_duckdb.sh install` or `<ds> <scale> <first\|repeat> <n>` | install, or time the single-machine competitor on 2 CPU / 2 GB | no |
| `10_answer.sh <ds>` | the business summary, and each table's snapshots and tags | no |
| `tests.sh` | the crafted-row checks that need no lake | no |
| `pipeline.sh <ds>` | tests, 04, 05, the improvement, maintenance dry run, 10, in order | **yes** |

From nothing to the answer on the development copy:

```bash
bash work/run/00_start.sh
bash work/run/01_generate.sh dev
bash work/run/pipeline.sh dev
```

`<ds>` is `dev`, `history` or `scale_3.0x`.
The 3× copy has no run script. It is made once from the history:

```bash
docker compose exec -T spark spark-submit /home/jovyan/work/jobs/tools/replicate_history.py --src history --dst /home/jovyan/data/scale_3.0x --copies 3
```

The timed series in the measurement report were run by `work/jobs/run_final_series.sh`.
That script repeats each run and logs the host clock.
Recovery after a failed run is in [runbooks/recovery.md](runbooks/recovery.md).

## Tests

- Run `bash work/run/tests.sh` for the checks that build their own rows and need no lake. It finds them itself: each
  `check_*.py` starts with `# suite: no-lake` or `# suite: lake`, and a check with neither stops the run.
- Every check finds `work/jobs` through `work/tests/jobs_path.py`, computed from the file's own location.
- One-off probes are not checks; they live in [work/probes/](work/probes/), each mapped to its evidence file.
- These checks read a built lake and take `--dataset`. Each script's header gives its usage:
  - `check_golden.py`
  - `check_month_equals_rebuild.py`
  - `check_classify_equals_reference.py`
  - `check_reconcile_fingerprints.py`
  - `check_read_lists_on_driver.py`
  - `check_month_reconcile_prunes.py`
  - `check_duckdb_equals_spark.py`
  - `check_change_request.py`
- Each check exits 0 on pass.
- Tests were written before the code they check. Their failing first runs are kept in evidence, for example `evidence/phase7_net_effect_tests_before.txt`.
