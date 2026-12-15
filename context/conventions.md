# Conventions: names, layout and file size

## Names

- Lowercase `snake_case`, descriptive, usually `noun_noun` or `verb_noun`: `build_history.py`, `profile_report.html`, `lake.kk.promo_performance`.
- No version suffixes (`_v2`, `_final`, `_new`); git keeps history. Dates only on one-per-event files (post-mortems).
- **Fixed by the brief or templates, keep exactly:** `data_findings.md`, `runtime_report.md`, `client_memo.md`, `improvement.md`, `decisions/ADR-001-short-slug.md`, `runbooks/recovery.md`, `postmortems/`.

## Size: easy to review

- Split by responsibility. A file that does two things is two files.
- **Code:** aim for under ~250 lines per file and under ~40 lines per function. Past that, split into a module.
- **Documents:** as long as the template needs and no longer; one topic per file.
- Don't create a file per experiment or per run. Reports are overwritten each run; throwaway work goes in `scratch/` (git-ignored) and is deleted.

## Target layout (create folders only when first needed)

```
work/jobs/
  config.py               # paths, catalog, Spark session, settings from .env
  schemas.py              # explicit StructType per raw source
  schema_gate.py          # compare incoming files with the contract; quarantine or stop loudly
  build_history.py        # orchestrates a full rebuild; --month YYYY-MM reprocesses one month
  steps/
    load_events.py        # raw events → curated events (+ rejects)
    load_orders.py        # raw orders and lines → curated (+ rejects)
    load_reference.py     # products, promotions
    apply_corrections.py  # Finance's corrections, with reasons and the before snapshot
  promo_performance.py    # the promotion lift table
  maintain_tables.py      # expire snapshots, orphans, compaction, manifests
  reconcile.py            # the left anti join check
  profile_exports.py      # profiling (Phase 1)
  baseline_alternative.py # the single-machine comparison (Phase 2)
work/tests/               # small crafted cases; month-reprocess = full-rebuild check
reports/                  # profile_report.html, reconcile_report.html (overwritten)
evidence/                 # measurements.csv, spark_ui/
decisions/  runbooks/  postmortems/  knowledge/
data_findings.md  runtime_report.md  client_memo.md  improvement.md
```

This is a starting shape, not a contract: split further if a file grows; merge if two files are tiny and always change together.

## Iceberg tables

`lake.kk.<noun>`, snake_case: `events`, `order_lines`, `orders`, `products`, `promotions`, `corrections`, `rejects`, `promo_performance`, `reconciliation`. Every table and column has a `COMMENT`.
