# Kloud Kart promotion history on Spark and Iceberg

Kloud Kart is an online retailer in Ghana. Nana Adjei has to set next quarter's promotion budget.
Marketing says flash sales pay for themselves; Finance says the discounts cost more than they bring in.
Her analyst's Pandas script answers the question per promotion, but it runs out of memory on the full two-year history.
This project gives three answers:

- **The business answer:** for every promotion, its net revenue, discount, orders and visits inside its window, against the same window on comparable ordinary days, so the lift is visible.
- **The engineering answer:** whether this needs a cluster at today's volume (about 4,000 orders a day) and at triple, proved by measured runs.
- **The asset:** a curated history in Apache Iceberg (catalog `lake`, namespace `lake.kk`), cleaned once, reconciled row by row, corrected with an audit trail, and queried with SQL.

The history runs from 2024-10-01 to 2026-09-30 inclusive (730 days).
Stack: Spark 4.1.2 in local mode and Iceberg 1.11.0.

## Results at a glance

Every figure has a row in [CLAIMS.md](CLAIMS.md), which names the command and the evidence file.
In `SUBMISSION_BUNDLE.md`, each cited log file is inlined with `.txt` added to its name.

| Question | Result | Evidence |
|---|---|---|
| Do promotions pay? | 72 of 72 promotions with a comparison earned more net revenue after discount than their ordinary windows. | `evidence/phase7_promo_answer_history.txt` |
| How large is the gain? | Lift GHS 413.7 M against GHS 103.3 M of discount given in the windows. | `evidence/phase7_promo_answer_history.txt` |
| Is the gain borrowed from the days around? | Over 5 days (the day before, the sale day, 3 days after), the 67 promotions with clean comparisons kept 101.8% of their window gain. Of the 74 promotions, 7 are left out by rule: 5 had another promotion of the same category (or a store-wide one) inside their comparison span, and 2 fall in the first weeks of the history with no clean span ([improvement.md, "What I built"](improvement.md#what-i-built)). | `evidence/phase7_net_effect_dry_run_history.txt` |
| What margin must a sale clear? | Break-even margin, median 19.95% over the same 67 promotions; across them it ranges widely, with 32 of the 67 at or under 20% and 61 of the 67 at or under 41.6% ([improvement.md](improvement.md#what-it-is-worth-to-nana)). This is a threshold computed under an assumption, not a measured margin: it assumes cost is a fixed share of list price ([ASSUMPTIONS.md](ASSUMPTIONS.md) A12), and the history holds no cost data to test that. | `evidence/phase7_net_effect_dry_run_history.txt` |
| Is a cluster needed? | No. DuckDB on 2 CPU / 2 GB builds the same 74-row promotion table as Spark in 221.6 s at today's volume and 818.3 s at triple (medians of 3 repeats). All 74 rows equal Spark's at 1× and on the first 3× run. | [ADR-005](decisions/ADR-005-is-distributed-justified.md), `evidence/measurements.csv` |
| Does the analyst's script cope? | No. On 2 CPU / 2 GB it was killed out of memory (exit 137) in 3 of 3 runs on the full history. | `evidence/phase2_analyst_history_r1.log` |
| Full rebuild under 20 min? | Missed by 40.5 s. Four full rebuilds of the submitted code (series final3, 4 CPU / 6 GB): their median is 1,240.5 s against the 1,200 s target. One of the four, at 1,198 s, came in under the target; the median did not. | `evidence/final3_rebuild_history_run1.log` |
| One month under 3 min? | Missed: month 2026-03, median 259 s of 4 runs against 180 s, at 4 CPU / 6 GB (series final3). It rewrites no other month. | `evidence/final3_month_check.log` |
| Is every raw row accounted for? | Yes. Every raw row is in a curated table or in `rejects` with a reason, checked after every build. | `work/reports/reconcile_history.json`; [data_findings.md](data_findings.md), "Reconciliation"; page [reports/reconcile_report.html](reports/reconcile_report.html) |
| Finance's corrections | GHS 347,582.51 of discount added on 1,884 order lines, each with its reason. | `evidence/phase3_step4_state_history.txt`, `evidence/phase5_history_run.log` |
| Drill 1: a write killed midway | No half-written table was visible. One rerun recovered it. | [post-mortem](postmortems/2026-12-18-drill1-killed-events-write.md) |
| Drill 2: a renamed column in a new export | The schema gate stopped the run 2.7 s after start, and nothing was written. | [post-mortem](postmortems/2026-12-18-drill2-changed-column.md) |

## Deliverables

| Deliverable | Path |
|---|---|
| Data diagnosis, ranked by danger, with reconciliation and false positives | [data_findings.md](data_findings.md) |
| How the pipeline works, step by step | [PIPELINE.md](PIPELINE.md) |
| Batch jobs: full rebuild, single month, promotion tables, maintenance | [work/jobs/](work/jobs/) |
| Run scripts, one per stage | [work/run/](work/run/) |
| Architecture decisions (6) | [decisions/](decisions/) |
| Measurement report | [runtime_report.md](runtime_report.md) |
| One-page memo to Nana | [client_memo.md](client_memo.md) |
| Improvement beyond the brief: does a promotion's gain survive the days around it? | [improvement.md](improvement.md), table `lake.kk.promo_net_effect` |
| Recovery runbook | [runbooks/recovery.md](runbooks/recovery.md) |
| Post-mortems for both drills | [postmortems/](postmortems/) |
| Incident log | [knowledge/incidents.yaml](knowledge/incidents.yaml) |
| Claims ledger: every number, its command and its evidence | [CLAIMS.md](CLAIMS.md) |
| Requirements traced to the brief | [REQUIREMENTS.md](REQUIREMENTS.md) |
| Assumptions | [ASSUMPTIONS.md](ASSUMPTIONS.md) |
| Risk register | [RISK_REGISTER.md](RISK_REGISTER.md) |
| Phase log, with every decision and its alternative | [PHASES.md](PHASES.md) |
| Run logs, event-log stage summaries, test outputs | [evidence/](evidence/) |
| Every timed run: wall time, peak memory, kills | [evidence/measurements.csv](evidence/measurements.csv) |
| Spark UI evidence, as stage metrics from the event logs | [evidence/spark_ui/README.md](evidence/spark_ui/README.md) |
| HTML reports: profiling, reconciliation | [reports/](reports/) |
| Everything above in one file, for the grader | [SUBMISSION_BUNDLE.md](SUBMISSION_BUNDLE.md) |

## Architecture in brief

The full description, with every rule and reject reason, is [PIPELINE.md](PIPELINE.md).

The pipeline runs as one Spark job, `work/jobs/build_history.py`, in this order:

1. **Raw exports** are read from the `kk-data` volume and never changed.
2. **The schema gate** checks every raw file against its contract. Any mismatch stops the run before anything is written.
3. **The curated tables** are loaded into Iceberg with explicit schemas and built-in Spark functions only.
4. **Finance's corrections** are merged once, on a tagged snapshot (`before_corrections`).
5. **Reconciliation** accounts for every raw row and records the result in `reconciliation`.
6. **The promotion tables** are built from the curated tables only.
7. **Maintenance** ([work/jobs/maintain_tables.py](work/jobs/maintain_tables.py), run separately) compacts files and removes expired snapshots and orphan files.

Tables in `lake.kk`, each with a `COMMENT` on the table and every column:

| Table | What it holds |
|---|---|
| `source_files` | every raw file checked by the gate, with a stable file id |
| `events` | clickstream events, de-duplicated, partitioned by day; the mid-lab change switched the spec from month to day as metadata only, and the next full rebuild wrote every day as its own file |
| `order_lines` | order lines, de-duplicated and corrected, partitioned by month |
| `products` | the product catalogue |
| `promotions` | the promotion calendar |
| `corrections_applied` | each Finance correction and how it was applied |
| `rejects` | every raw row left out, with its reason |
| `reconciliation` | raw rows against curated rows plus rejects, per file and month |
| `promo_windows` | each promotion window and its comparison windows |
| `promo_performance` | per promotion: views, cart adds, purchases, orders, net revenue, discount and lift |
| `promo_net_effect` | the improvement: the gain over 5 days around each window |

Code layout:

| Path | What it is |
|---|---|
| `work/jobs/build_history.py` | the full rebuild, or one month with `--month` |
| `work/jobs/steps/` | one module per pipeline step |
| [work/jobs/schema_gate.py](work/jobs/schema_gate.py), [work/jobs/schemas.py](work/jobs/schemas.py) | the gate and the explicit schemas |
| `work/jobs/ddl/` | table DDL and comments |
| [work/jobs/build_promo_performance.py](work/jobs/build_promo_performance.py), [work/jobs/build_promo_net_effect.py](work/jobs/build_promo_net_effect.py) | the promotion tables, rebuilt from the curated tables |
| `work/jobs/maintain_tables.py` | compaction, snapshot expiry, orphan removal |
| `work/jobs/baseline_duckdb.py` | the single-machine competitor |
| `work/jobs/profiling/` | profiling of the raw exports |
| `work/jobs/tools/` | event-log readers, the business summary, the bundle builder |
| `work/run/` | one script per stage, from starting the containers to the answer |
| `work/tests/` | checks written before the code; each exits 0 on pass |
| `work/probes/` | one-off investigations behind a design change, each mapped to its evidence file |

## Key decisions

- [ADR-001](decisions/ADR-001-net-revenue-definition.md): Net revenue counts delivered and pending lines, not cancelled or returned ones.
- [ADR-002](decisions/ADR-002-promotion-baseline.md): Each promotion is compared with the median of its 4 latest clean same-weekday windows.
- [ADR-003](decisions/ADR-003-duplicates-and-corrections.md): Duplicates are rejected with a reason, and Finance's corrections are merged once on a tagged snapshot.
- [ADR-004](decisions/ADR-004-table-layout.md): Events are partitioned by day and order lines by month, as zstd Parquet with one file per partition.
- [ADR-005](decisions/ADR-005-is-distributed-justified.md): One small machine is enough for Nana's answer, today and at triple; Spark is kept for the curated history.
- [ADR-006](decisions/ADR-006-uneven-work-across-tasks.md): Uneven tasks are measured on every timed run and fixed only where they cost time; no salting.

## Known limits

- **Full rebuild target missed.** On the submitted code, series final3 (64 shuffle partitions, `SERIES=final3 REBUILDS=4 MONTH_RUNS=4 bash work/jobs/run_final_series.sh`; logs `evidence/final3_rebuild_history_run1.log` to `run4`), the median of 4 rebuilds is 1,240.5 s, 40.5 s over 20 min.
- **One-month target missed.** Same series final3: month 2026-03 has a median of 259 s over 4 runs, 79 s over 3 min (`evidence/final3_month_history_2026-03_run1.log` to `run4`).
- **The earlier series, for comparison.** Series final2 (200 shuffle partitions, `SERIES=final2 REBUILDS=3 MONTH_RUNS=3 work/jobs/run_final_series.sh`; `evidence/final2_rebuild_history_run1.log` to `run3`, `evidence/final2_month_history_2026-03_run1.log` to `run3`): rebuild median 1,217 s, month median 278 s. The gap and the fixes not built: [runtime_report.md, "Gap to the targets, and what would close it"](runtime_report.md#gap-to-the-targets-and-what-would-close-it).
- **No cost data.** The history holds no cost of goods, so the break-even margin rests on assumption A12.
- **Rollback rehearsed on dev only.** `rollback_to_snapshot` brought all 10 dev tables back after a month run (runbook section 6, `evidence/phase7_rollback_rehearsal_dev.log`); it has not been run on the history, and runbook section 6 marks that step unverified there.
- **No history-server screenshots.** Spark UI evidence is stage and task metrics read from the event logs as text ([evidence/spark_ui/README.md](evidence/spark_ui/README.md)).

## Note on the lab material

The lab brief, the grading rubric and the reference texts belong to the course and are not in this repository.
Where a document here relies on the brief, it quotes the words it relies on.
Line numbers given with those quotes refer to the course's copy of the brief.

## Running it

Everything runs on your own machine in Docker. You need Docker Desktop (or
Docker Engine with Compose v2), about 8 GB of free RAM and about 12 GB of free
disk (the image is about 7 GB; the full history is a few GB).

On Windows with Git Bash, run `export MSYS2_ARG_CONV_EXCL='*'; export MSYS_NO_PATHCONV=1` first, so container paths are not rewritten.

| File | What it is |
|---|---|
| `docker-compose.yml` | JupyterLab with PySpark 4.1 (local mode), the Iceberg runtime, the Spark UI, an optional history server, and the 2 GB "laptop" for the Pandas baseline |
| `spark-defaults.conf` | Mounted into the container: loads Iceberg and defines the catalog `lake` |
| `generate_history.py` | Rebuilds the two-year export for your cohort |
| `analyst_promo_report.py` | Adwoa's Pandas script, exactly as she runs it |
| `.env.example` | Variables to copy into `.env` (your own copy holds the token, so it is git-ignored and never committed) |

### 1. Start the environment

```bash
cp .env.example .env            # set COHORT and a JUPYTER_TOKEN of your own
docker compose up -d            # first start downloads the image and the Iceberg jar
docker compose ps               # iceberg-jar should show "exited (0)", spark "running"
```

Open `http://localhost:8888/lab?token=<your JUPYTER_TOKEN>`. While a Spark
session is running, its UI is at `http://localhost:4040` (a second session at
the same time gets 4041). If a port is taken on your machine, change it in `.env`.

The Spark container is pinned to 4 CPUs and 6 GB of memory with no swap. Don't
change the limits: your measurements have to be comparable with everyone else's.

### 2. Generate the history

Run the generator inside the container, so it writes straight into the data
volume:

```bash
# a small copy for development (a few minutes)
docker compose exec spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out /home/jovyan/data/dev --scale 0.02'

# the full two-year history (allow 20-40 minutes)
docker compose exec spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out /home/jovyan/data/history'
```

`$COHORT` is read inside the container from your `.env`: set it to the cohort
name you were given, exactly. The same cohort and scale always produce the
same data. The output folder must not already contain anything.

### 3. Where things live

| Path in the container | Stored in | What goes there |
|---|---|---|
| `/home/jovyan/work` | `./work` on your disk | your code, notebooks, ADRs and reports |
| `/home/jovyan/data` | Docker volume `kk-data` | the generated exports (treat as read-only) |
| `/home/jovyan/lake/warehouse` | Docker volume `kk-lake` | the Iceberg catalog `lake` |
| `/home/jovyan/lake/spark-events` | Docker volume `kk-lake` | Spark event logs |

The data and warehouse live in volumes, not in `./work`, because bind-mounted
folders are slow for thousands of files on Windows and macOS, and that
slowness would end up in your measurements. Browse them in JupyterLab's
terminal or with `docker compose exec spark bash`.

### 4. Run a batch job

For anything you time, submit a script rather than running notebook cells:

```bash
docker compose exec spark spark-submit /home/jovyan/work/jobs/<your_job>.py
```

`spark-defaults.conf` sets up Iceberg, the `lake` catalog, 4 GB of driver
memory and event logging. It deliberately leaves every performance setting at
Spark's default. Set those in your own code.

To see the UI of a job that has already finished:

```bash
docker compose --profile history up -d spark-history
# then http://localhost:18080
```

The quickest path from nothing to the answer, on the development copy, uses the scripts in `work/run/` ([PIPELINE.md](PIPELINE.md), "Running it"):

```bash
bash work/run/00_start.sh
bash work/run/01_generate.sh dev
bash work/run/pipeline.sh dev
```

The same jobs called directly. `--dataset` is `dev` (`lake.kk_dev`), `history` (`lake.kk`) or `scale_3.0x` (`lake.kk_3x`):

```bash
J=/home/jovyan/work/jobs
docker compose exec -T spark spark-submit $J/build_history.py --dataset history                  # full rebuild
docker compose exec -T spark spark-submit $J/build_history.py --dataset history --month 2026-03  # one month alone
docker compose exec -T spark spark-submit $J/build_promo_performance.py --dataset history        # promotion tables only
docker compose exec -T spark spark-submit $J/build_promo_net_effect.py --dataset history --dry-run  # improvement, write nothing
docker compose exec -T spark spark-submit $J/maintain_tables.py --dataset history --dry-run      # list maintenance candidates
docker compose exec -T spark spark-submit $J/tools/promo_answer.py --dataset history             # read-only business summary
```

Recovery after a failed run is in [runbooks/recovery.md](runbooks/recovery.md).

Each check in `work/tests/` runs the same way and exits 0 on pass, for example:

```bash
docker compose exec -T spark spark-submit /home/jovyan/work/tests/check_promo_net_effect.py
```

### 5. Run the Pandas baseline

```bash
docker compose --profile baseline run --rm pandas
echo $?     # 137 means the kernel killed it for running out of memory
```

It runs Adwoa's script against `/home/jovyan/data/history` with 2 GB of memory
and 2 CPUs, and writes `work/baseline_report.csv` (created by the run, not in the repository) if it gets that far. To point
it at another generated copy, for example the dev one:

```bash
BASELINE_DATASET=dev docker compose --profile baseline run --rm pandas
```

Watch its memory from another terminal with `docker stats`.

The single-machine competitor runs on the same 2 CPU / 2 GB laptop. Install DuckDB once, then time a run:

```bash
docker compose exec -T spark pip install --no-cache-dir --target /home/jovyan/work/.alt-libs -r /home/jovyan/work/requirements-alt.txt
bash work/jobs/measure_laptop_run.sh duckdb history 1.0 repeat 1
```

The version is pinned in `work/requirements-alt.txt` (`duckdb==2.0.1`, the version measured: `evidence/phase4_duckdb_install.txt`), so the 221.6 s and 818.3 s figures rerun on the same library. The install creates `work/.alt-libs`, which is git-ignored. [work/jobs/measure_laptop_run.sh](work/jobs/measure_laptop_run.sh) records the time, the peak memory and any out-of-memory kill in `evidence/measurements.csv`.

### 6. Reset

```bash
docker compose down        # stop; keeps the data, the warehouse and the jar
docker compose down -v     # also deletes the generated data and the warehouse
```

### Build the submission bundle

```bash
python work/jobs/tools/submission_bundle.py <staging folder outside the repo>
```

## Acknowledgement of AI use

This project was built with Claude (Anthropic) as an AI assistant, through Claude Code.
Claude drafted code, tests, documents and analysis under the student's direction.
The student set the decisions, which are recorded and approved in [PHASES.md](PHASES.md).
The student ran every job that wrote to the lake and every timed run, and reviewed the outputs.
Every figure traces to a run recorded in [evidence/](evidence/) and [CLAIMS.md](CLAIMS.md).
No personal data and no secrets were shared with the assistant beyond the repository.
