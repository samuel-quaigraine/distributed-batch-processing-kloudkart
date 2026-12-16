-- One row per run, source and month (events) or export file (order lines): did every raw row reach a
-- curated table or rejects? Tables created before step 3 get source_file from
-- reconciliation_add_source_file.sql (schema evolution, no rewrite).
-- common/lake.ensure_table fills {ns} with str.format, so literal braces are written doubled.
CREATE TABLE IF NOT EXISTS {ns}.reconciliation (
  run_id              STRING    COMMENT 'Pipeline run that produced this check.',
  source              STRING    COMMENT 'Raw source: events_old, events_new, order_lines, products, promotions or corrections (same values as rejects.source).',
  data_month          STRING    COMMENT 'Month (yyyy-MM) by the row''s business time (event_ts for events). Months outside the history (e.g. 2024-09, 2026-10) appear with curated = 0. NULL for reference data, which has no month, and for order lines, which balance per export file (source_file).',
  raw_rows            BIGINT    COMMENT 'Raw rows read for this source and month, with the explicit schema.',
  curated_rows        BIGINT    COMMENT 'Rows of this source and month in the curated table.',
  rejected_rows       BIGINT    COMMENT 'Rows of this source and month in rejects, all reasons.',
  rejected_by_reason  STRING    COMMENT 'Rejected rows per reason_code as JSON, e.g. {{"DUPLICATE_EVENT": 8242}}.',
  balance_ok          BOOLEAN   COMMENT 'raw_rows = curated_rows + rejected_rows. A false value fails the run.',
  checked_at          TIMESTAMP COMMENT 'When the check ran (UTC).',
  source_file         STRING    COMMENT 'Raw export file this row balances, for sources checked per file (order_lines: one export per month, decision 3.8). NULL for sources checked per month or in total.'
)
USING iceberg
COMMENT 'Row reconciliation per run, source and month (events) or export file (order_lines): raw = curated + rejected. Run-level checks (gate total equals rows read; anti joins between raw, curated and rejects) are in work/reports/reconcile_<dataset>.json.'
TBLPROPERTIES ('format-version' = '2')
