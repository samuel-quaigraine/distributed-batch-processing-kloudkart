-- Every raw export file the schema gate has checked, with a small stable number for each (redesign STEP 1).
CREATE TABLE IF NOT EXISTS {ns}.source_files (
  file_id     INT       COMMENT 'Stable number of the raw file. Assigned once, when the file is first checked: on the first build in order of source_file, later files after the highest existing number. Never reused or renumbered. events and rejects store this number instead of the file path.',
  source_file STRING    COMMENT 'Raw file path exactly as Spark reports it (_metadata.file_path), e.g. file:/home/jovyan/data/history/clickstream/ingest_date=2026-03-01/part-00000.parquet.',
  source      STRING    COMMENT 'Raw source the schema gate matched: events_old, events_new, order_lines, products, promotions or corrections.',
  file_month  STRING    COMMENT 'Month (yyyy-MM) named by the file''s folder: year=/month= or ingest_date= for clickstream, export_date= for orders. NULL for reference data and corrections. A clickstream file can hold a few events of the next or previous month (data_findings.md); the month of a row is in its own table.',
  row_count   BIGINT    COMMENT 'Data rows in the file, as the schema gate counted them (Parquet footer, or CSV lines minus the header). Raw exports never change, so a file whose count differs on a later run stops the build.',
  first_run_id STRING   COMMENT 'Pipeline run that first checked the file and assigned its file_id.'
)
USING iceberg
COMMENT 'Lookup of raw export files: file_id to path, source, folder month and row count. Join on file_id to turn events.file_id or rejects.file_id back into the raw file path.'
TBLPROPERTIES ('format-version' = '2')
