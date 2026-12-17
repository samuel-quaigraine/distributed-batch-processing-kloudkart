-- Every raw row that did not reach a curated table, with the reason, written when it was rejected.
CREATE TABLE IF NOT EXISTS {ns}.rejects (
  source         STRING    COMMENT 'Raw source: events_old, events_new, order_lines, products, promotions or corrections.',
  source_file    STRING    COMMENT 'Raw file the row came from.',
  source_row     BIGINT    COMMENT 'Row position in that file, from 0 (Parquet row index; CSV data row in file order). With source_file, the exact raw row.',
  file_id        INT       COMMENT 'Number of source_file in source_files (the same number events.file_id uses).',
  row_index      BIGINT    COMMENT 'Equal to source_row, under the name events uses.',
  raw_key        BIGINT    COMMENT 'The exact raw row as one number: file_id times 2^32 plus row_index, as in events.raw_key.',
  reason_code    STRING    COMMENT 'Why the row was not kept, e.g. DUPLICATE_EVENT, REEXPORT_DUPLICATE, OUT_OF_HISTORY, INVALID_VALUE, NO_MATCHING_LINE, NO_CHANGE, REPEATED_CORRECTION. See data_findings.md.',
  reason_detail  STRING    COMMENT 'Human-readable detail: which check failed, or which kept row superseded this one.',
  data_month     STRING    COMMENT 'Month (yyyy-MM) the row belongs to by its corrected business time, so a single-month reprocess can reconcile alone. NULL for reference data.',
  payload        STRING    COMMENT 'The raw row as JSON, so a reject can be inspected without the raw file.',
  run_id         STRING    COMMENT 'Pipeline run that rejected the row.',
  rejected_at    TIMESTAMP COMMENT 'When the row was rejected (UTC).'
)
USING iceberg
PARTITIONED BY (source)
COMMENT 'Quarantine for raw rows that did not reach a curated table, one row per raw row, with a reason code. raw rows = curated rows + rejects, per source and month.'
TBLPROPERTIES ('format-version' = '2')
