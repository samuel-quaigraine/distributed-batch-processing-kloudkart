# Lab 05A phases

Work through these in order. Each phase has a finish line; don't start the next until it's met (phases 1 and 2 may overlap). At the end of each phase, update the **Status** line and tell the student what was done, what was found and what's next.

The student wants to **understand** each phase, not just finish it. Before starting a phase, explain in a few sentences what it's for and how it serves Nana. At the end, summarise what was learned.

Before marking any phase done: run `graded-project-guard`, check the phase's evidence against `context/grading_rubric.md`, and `/verify` the "done when". Review new code with `/python-review`.

Efficiency rules: develop on the small `--scale` copy, run the full history only to confirm and measure; reuse the skills; don't redo work that a later phase redoes anyway.

---

## Phase 0: Setup
**Graded under:** all of them indirectly (numbers only count from the pinned containers).
**Why:** every number we report must come from the pinned containers, so the environment must be right before anything is measured.

1. Read the setup files in the project root: `README.md`, `docker-compose.yml`, `.env.example`, `spark-defaults.conf`. Follow them; don't invent setup.
2. Create `.env` from `.env.example`. Check `.gitignore` excludes `.env` before any commit.
3. Start the stack. Confirm the limits with `docker inspect` / `docker stats`: Spark 4 CPUs / 6 GB / no swap; "laptop" 2 CPUs / 2 GB. Confirm Docker Desktop has at least ~10 GB available (`docker info`).
4. Generate a small dev copy (`--scale`) and then the full history for the cohort (ask the student for the cohort name).
5. Open the Spark UI (4040) and the history server; confirm event logs are written.

**Done when:** stack up, limits verified and written down, both data copies generated, the UI and history server reachable.
**Status:** done (2026-12-14)

### Phase 0 record (verified 2026-12-14)

**Host and versions** (evidence: `evidence/phase0_limits.txt`)
- Windows 11, 32 GB RAM; Docker Desktop on WSL 2 with 8 CPUs and 15.5 GiB (16,653,119,488 bytes) available to Docker.
- Docker engine 29.9.2; Docker Compose v5.6.1.
- Image `quay.io/jupyter/pyspark-notebook:2026-07-13`: **Spark 4.1.2** (not 4.1.3), Python 3.13.14. Java 21 per the image comment; not checked.
- Iceberg runtime `iceberg-spark-runtime-4.1_2.13-1.11.0.jar`, 47,959,591 bytes, SHA-1 checked by the `iceberg-jar` service.

**Pinned limits on the running `spark` container**

| Source | CPU | Memory | Swap |
|---|---|---|---|
| `docker inspect` | 4,000,000,000 nanoCPUs = 4 | 6,442,450,944 B = 6 GiB | memswap = memory, so none |
| cgroup inside the container | `400000 100000` = 4 | 6,442,450,944 | `memory.swap.max` = 0 |
| JVM (`-XshowSettings:system`) | Effective CPU Count 4 | Memory Limit 6.00G | Memory & Swap 6.00G |
| Spark session | `defaultParallelism` = 4 | driver memory 4g (from `spark-defaults.conf`) | n/a |

The "laptop" (`pandas`) service: 2 CPUs, 2 GiB and no swap in `docker-compose.yml`. It is verified on the running container in Phase 2.

**Environment check** (`work/jobs/check_environment.py`, evidence: `evidence/phase0_check_environment.txt`): `RESULT: PASS`.
- Config values carry no carriage return, although `spark-defaults.conf` has 28 CRLF lines.
- The `lake` catalog loads (0 namespaces).
- A 10,000,000-row sum returns the expected 49,999,995,000,000.
- Event log written: `lake/spark-events/eventlog_v2_local-1797262650349`.

**URLs** (all bound to 127.0.0.1)
- JupyterLab: http://localhost:8888 (token in `.env`). Reached.
- Live Spark UI: http://localhost:4040, and 4041 for a second session. Only exists while a session runs. Reached during the check.
- History server: http://localhost:18080 after `docker compose --profile history up -d spark-history`. Reached: lists `phase0_check_environment` (completed, 97.8 s, driver 4 cores). Docker shows it "unhealthy" because the image health check probes Jupyter, which does not run there; harmless.

**Data** (cohort `cohort_1`, generator v2026.09; volume `kk-data`)

| Copy | Path in container | Command | Generator time | Files | Size |
|---|---|---|---|---|---|
| Dev | `/home/jovyan/data/dev` | `--scale 0.02` | 17 s | 9,224 Parquet | 0.08 GB (113 MB on disk) |
| Full | `/home/jovyan/data/history` | `--scale 1.0` | 194 s | 9,255 Parquet | 2.16 GB; 107,493,893 events |

Evidence: `evidence/phase0_generate_dev.txt` and `evidence/phase0_generate_history.txt`. Both copies have the same top-level folders: `clickstream`, `corrections`, `orders`, `reference`.

**Setup notes**
- Host commands run in Git Bash. Set `MSYS2_ARG_CONV_EXCL='*'` and `MSYS_NO_PATHCONV=1` first, or container paths get rewritten.
- Run Python through `spark-submit`, not `docker compose exec spark python`. The image adds PySpark to `PYTHONPATH` only for Jupyter kernels.
- The first `docker compose up -d` failed: `iceberg-jar` could not resolve DNS right after the image pull. The retry passed without any change.
- To note for Phase 1: about 9,200 files for 80 MB in the dev copy (small files). The clickstream partitions listed first begin at `ingest_date=2025-07-14`, around the platform move.

## Phase 1: Diagnose
**Graded under:** 1 Analyze.
**Why:** you can't clean or trust what you haven't looked at; this phase produces `data_findings.md`, which is graded on its own.

1. `/profile-exports` the dev copy, then confirm on the full history.
2. Settle every item in `context/data_hypotheses.md` (confirmed → finding, plus a pipeline rule and a reason code; ruled out → "Looked wrong, is not wrong"; untested → "Could not verify"). Add every new problem found.
3. Write explicit schemas to `work/jobs/schemas.py`.
4. Draft `data_findings.md` using `h3lp/` templates, ranked by danger to the promotion decision, with counts that reconcile. Fill "Looked wrong, is not wrong": the decoys are graded.
5. The student writes a dated three-sentence guess: "does this job need Spark?" (kept for comparison in Phase 7). **Kept in [`evidence/phase1_spark_guess.md`](evidence/phase1_spark_guess.md)** (2026-12-15).

**Done when:** every finding ranked with evidence; schemas written.
**Status:** done (2026-12-15). Closed after a code review of the shift check and the report: two possible double-counts ruled out on the data (`evidence/phase1_review_checks.txt`), the code hardened, the check rerun with identical published numbers. `data_findings.md` fact-checked line by line against the evidence: three wording errors corrected (29% of app sale orders recorded after their sale; 38,689 flash lines at 120–180 min, not 39,189; only Black Friday has 24-hour windows). `ASSUMPTIONS.md` (A1–A9) and `RISK_REGISTER.md` (10 ranked risks plus exclusion checks) filled; REQUIREMENTS R19, R30, R31 ticked. The student approved `data_findings.md` on condition that it is factual; the guess is in `evidence/phase1_spark_guess.md`.

### Phase 1 resume note (2026-12-14)

**Built** (all in `work/jobs/`):
- `config.py`: paths and a UTC Spark session.
- `schemas.py`: explicit schemas, two per clickstream and orders version.
- `common/logs.py`: shared logger.
- `profiling/`: `inventory.py`, `readers.py`, `helpers.py`, `checks_*.py`, `run_profile.py`.
- Raw `dev/` and `history/` are `chmod a-w`. The SHA-256 manifest is in `evidence/raw_manifest_history.sha256`.

**Results:**
- `work/reports/inventory_{dev,history}.json`: footer scan, complete for both.
- `work/reports/profile_dev.json`: all sections on dev, 8m43s.
- The `followup` section was rerunning with a by-channel breakdown when paused. It finished on 2026-12-15.
- `work/reports/profile_history.json`: all 9 sections on history, 2026-12-15, 36m50s on 4 CPU / 6 GB (log: `evidence/phase1_profile_history.log`). Leads 2, 3, 6 and 7 hold at about 50x the dev counts. Lead 4 is narrowed: the old platform's last event is 2025-07-12 00:35:57 and the new platform's first is 2025-07-13 23:16:45 (a ~47 h gap); orders: 36 on 2025-07-12 (15-day median 3,300), 0 on 2025-07-13. New: 113 events before 2024-10-01 and 470 after 2026-09-30 (H8); 158,061 old-platform events filed in the next month's folder.

**Leads so far** (dev unless noted; confirm on history):
1. Platform move (history, `[high]`): event names `page_view`/`cart_add` became `view`/`add_to_cart`; price `price_ghs` DOUBLE became `price_pesewas` BIGINT; ID formats changed; new column `app_version`.
2. Orders re-export `2026-01-05` duplicates the Nov-2025 export (4,296 lines): 3,733 identical, 563 differ only in `status`. Double-counts Black Friday 2025.
3. New-platform duplicate events: 8,242 rows, all in Feb 2026, each in 2 daily files.
4. Two-day outage at the switch: no events and no orders on 2025-07-12/13.
5. Clickstream time zone: both platforms peak at 20:00 and promo traffic peaks at offset 0-1 h, so the time-zone suspicion is ruled out (decoy).
6. **Resolved on dev (`[high, dev]`):** `order_ts` is +60 min **only for `app` orders, only Mar 2025 to Apr 2026** (42-45% of purchases in those months, 0% outside; flat across hours, so not daylight saving). This pushes app orders out of the end of promo windows (the 758 lines). Rule: subtract 1 h for app orders in the affected range. **Confirmed on history 2026-12-15 `[high]`** (`work/jobs/profiling/check_order_ts_shift.py`, `work/reports/order_ts_shift_history.json`, `evidence/phase1_order_ts_shift_edges_history.txt`): the shift applies to app orders whose true time (the purchase event) is in [2025-03-01 00:00, 2026-05-01 00:00). It is 724,621 of 724,622 app orders inside that range and 0 of 520,251 outside; the one exception was bought at 23:59:38 and recorded at 00:00:19 on 2026-05-01, so the cut-off goes by order time, not purchase date. It spans the old platform and app versions 5.0.2 to 5.4.4. Every order in all 3 channels has a purchase event (2,894,210 matched, 0 unmatched). Flash-sale app orders by raw `order_ts`: 65,128, against 85,089 by purchase time (-23.5%); 24,884 pushed out, 4,923 pulled in. All flash-sale orders: 178,172 against 197,609 (-9.8%). The raw-`order_ts` hour 2026-05-01 00:00-01:00 holds both shifted and unshifted orders, so use the purchase event time to settle it. One app purchase on 2025-07-13, an outage day: check against lead 4.
7. Corrections: 30 app lines with discount 0 (all matched); 5 "customer complaint refund" rows with 8-digit order IDs match no order; 2 keys corrected twice with the same value.
8. `customer_id`: v1 is an int; v2 is `C` + 7 zero-padded digits.
9. Probable decoys: FREEGIFT zero-price lines (code not in calendar); web/desktop have no `app_version`; search events have no product/price; Lagos ~5%; Black Friday 24 h with category `ALL`; empty `year=2024/month=09` file; old-platform guests have NULL `customer_id` (never on purchases).

**Done 2026-12-15:** lead 6's boundaries confirmed on history; full history profile run; `reports/profile_report.html` built: 8 charts, hover values, a table view per chart, light and dark mode; checked by headless-Edge screenshots (`work/jobs/profiling/build_profile_report.py` plus `report_charts.py`, `report_svg.py`, `report_content.py`, `report_assets.py`; standard library only; rerun with `python work/jobs/profiling/build_profile_report.py`); H1-H8 settled (results table at the end of `context/data_hypotheses.md`); `data_findings.md` drafted with F-01..F-09, the reconciliation, 10 decoys and "Could not verify"; Phase 1 claims added to `CLAIMS.md`. Correction made on the way: Finance's corrections add GHS 347,582.51 over the 1,884 distinct lines, not the 347,812.51 the profile sums (it counts the 2 repeated lines twice; `evidence/phase1_corrections_distinct_total.txt`).

**Next (to close Phase 1), done 2026-12-15:** the student reviews `data_findings.md`; the student writes the dated "does this need Spark?" guess; `/python-review` on `check_order_ts_shift.py` and `build_profile_report.py`; graded-project-guard check against rubric criterion 1; then set Status to done.

## Phase 2: Baseline
**Graded under:** 1 Analyze; 5 Reasoning.
**Why:** proves *why* the current approach fails and gives the alternative the "is distributed justified" ADR needs.

1. `/measure-run` Adwoa's `analyst_promo_report.py` unchanged in the 2 GB container: exit code, peak memory, where it dies, the largest `--scale` it survives.
2. Run at least one single-machine alternative (e.g. DuckDB or Polars) on the same data and output, pinned, timed, with peak memory.

**Done when:** the three numbers and the alternative's numbers are in `evidence/measurements.csv`.
**Status:** done (2026-12-15). All runs on 2 CPU / 2 GB, recorded in `evidence/measurements.csv` (24 rows) with one log per run, numbers in `CLAIMS.md`. Analyst script unchanged (sha256 checked every run): on the full history it is killed 3 of 3 (exit 137) after 29–37 s while still reading the clickstream files; it survives scale 0.02 reliably (median 41.7 s, peak RSS ≤1,560 MiB), 0.03 is the breaking point (1 of 4) and 0.04 dies 3 of 3. The single-machine alternative is Pandas rewritten (`work/jobs/baseline_alternative.py`: needed columns only, batch reads, keep in-window rows; nothing installed), proved equal to the analyst's output on 74 of 74 promotions at 0.02 and 0.03. It runs the full history in a median 46.3 s (peak RSS ≤1,303 MiB) and is killed at 2× volume (scale 2.0, the generator maximum), so its limit on 2 GB lies between 1× and 2×. Peak memory is the script's own resident peak (`work/jobs/peak_rss_launcher.py`); the container counter also counts file cache. Generated copies `scale_0.03`, `scale_0.04` and `scale_2.0` sit beside `dev` and `history` in the data volume and are treated as read-only like them. The 3× point needs replicated data (Phase 4).

## Phase 3: Build
**Graded under:** 2 Pipeline quality; 3 Table format operations.
**Why:** the curated history is the asset Nana keeps; it must be correct, explainable and re-runnable.

1. PySpark batch jobs in `work/jobs/`, built-ins only, explicit schemas, raw untouched.
2. Curated Iceberg tables in `lake` with `COMMENT`s on every table and column: events, orders/order lines, products, promotions; a rejects/quarantine table with reason codes; the **schema gate** on every raw read.
3. Duplicates handled per the profile findings; Finance's corrections merged so that **before and after** are both showable by time travel (record the snapshot before the corrections). Give each **awkward row** a stated rule: corrections that match no line, hit a line twice, conflict, or target a duplicated line.
4. The **promotion-performance table**: per promotion, views, cart adds, purchases, orders and net revenue inside the window vs. comparable ordinary windows, plus lift (see `context/promotion_lift.md`).
5. Commands: full rebuild; **single-month reprocess** (touches only that month); **maintenance job** (expire snapshots, remove orphan files, compact, rewrite manifests), recording its **effect** (file counts, snapshot counts, bytes before and after).
6. A test in `work/tests/` proving a **single-month reprocess gives the same result as a full rebuild** (per-month row counts plus a checksum of key columns).
7. `/reconcile-rows` after every build.

**Done when:** a full rebuild runs end to end from the exports and `.env`; `/reconcile-rows` balances to zero for every source and month; the month-equals-rebuild test passes.
**Status:** not started

## Phase 4: Measure and tune
**Graded under:** 2 Pipeline quality; 4 File layout; 1 Analyze (Spark UI evidence).
**Why:** the targets (< 20 min rebuild, < 3 min one month) must be measured, and every speed claim needs Spark UI evidence.

1. `/measure-run` the full rebuild and a single-month reprocess (prove the other months were untouched).
2. Find the slow stages in the UI; tune one change at a time (shuffle partitions, AQE, broadcast, skew), with before/after rows, failures included.
3. File-layout experiments: file count and size, compression, partitioning → **file counts, bytes scanned and runtime**, measured on the queries Adwoa (last 90 days by day and category) and Module 5B will actually run.
4. Run at about 3× volume; find the flip point if within reach.

**Done when:** both targets met with margin, or an honest miss documented with numbers; `runtime_report.md` drafted.
**Status:** not started

## Phase 5: Change request
**Graded under:** 3 Table format operations.
**Why:** Nana was burned by rebuilds; this proves the history can change without one.

1. Last 90 days by day and category: partition evolution (`ADD` or `REPLACE PARTITION FIELD`). Whether to rewrite the hot 90 days is an ADR decision with its cost.
2. `ALTER TABLE … ADD COLUMNS (correction_reason …)` and populate it for corrected lines going forward.
3. Verify: no data files rewritten (metadata tables), queries across the change are correct, the reconciliation still balances, the maintenance job still works.

**Done when:** all checks pass and are written down.
**Status:** not started

## Phase 6: Resilience (ready as soon as Phase 3 works; the drills are unannounced)
**Graded under:** 7 Operate.
**Why:** the night-time failure is handled by someone else using your runbook.

1. Write `runbooks/recovery.md`: how to tell whether a run finished; recover a failed run; re-run one month safely; roll a table back to a known-good snapshot; clean up orphans.
2. Rehearse both drills yourself: kill a job mid-write; drop an export with a changed column. Use `/incident-drill`.
3. When the real drills happen: `/incident-drill`, then a blameless post-mortem in `postmortems/` within a day, and update the runbook. Follow-up actions must be **done**, not only listed.

**Done when:** the runbook has been followed successfully in a rehearsal of both drills.
**Status:** not started

## Phase 7: Write-up
**Graded under:** 5 Reasoning; 6 What reaches the client; and the final check covers all seven.
**Why:** the documents carry most of the marks, and the memo is what Nana actually reads.

1. 4–6 ADRs in `decisions/` (template in `h3lp/`). Minimum: is distributed justified now and at 3× (with the alternative actually run and the flip point); curated table layout; duplicates and corrections; skew. Candidates: comparable-day baseline; schema gate / Drill 2 handling.
2. Finalise `runtime_report.md` and `data_findings.md`.
3. `client_memo.md`: one page, business language, **no tool names**.
4. One improvement beyond the brief, built, plus `improvement.md`.
5. Final check: every line of `context/must_dos.md` and the brief's deliverables ticked, with a path to the evidence. Compare the Phase 1 guess ([`evidence/phase1_spark_guess.md`](evidence/phase1_spark_guess.md)) with the final verdict.

**Done when:** every deliverable is present and checked.
**Status:** not started
