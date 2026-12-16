-- Migration (Phase 3 step 3, 2026-12-15): order lines balance per export file (PHASES.md 3.8).
-- Metadata only: Iceberg adds the column and changes the comments without rewriting data files.
-- Run by steps/reconcile.migrate when {ns}.reconciliation has no source_file column; the text
-- matches reconciliation.sql, which creates new tables with the column already in place.
ALTER TABLE {ns}.reconciliation ADD COLUMNS (source_file STRING COMMENT 'Raw export file this row balances, for sources checked per file (order_lines: one export per month, decision 3.8). NULL for sources checked per month or in total.');
ALTER TABLE {ns}.reconciliation ALTER COLUMN data_month COMMENT 'Month (yyyy-MM) by the row''s business time (event_ts for events). Months outside the history (e.g. 2024-09, 2026-10) appear with curated = 0. NULL for reference data, which has no month, and for order lines, which balance per export file (source_file).';
ALTER TABLE {ns}.reconciliation SET TBLPROPERTIES ('comment' = 'Row reconciliation per run, source and month (events) or export file (order_lines): raw = curated + rejected. Run-level checks (gate total equals rows read; anti joins between raw, curated and rejects) are in work/reports/reconcile_<dataset>.json.')
