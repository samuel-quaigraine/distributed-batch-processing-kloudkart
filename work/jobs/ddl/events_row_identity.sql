-- Redesign STEP 1: events stores file_id, row_index and raw_key instead of the path (metadata only; old
-- data files keep their bytes, and time travel to older snapshots still shows source_file).
-- Run by steps/row_identity.migrate only before a full rebuild, which rewrites every row.
ALTER TABLE {ns}.events ADD COLUMN file_id INT COMMENT 'Raw Parquet file the row was read from, as its number in source_files (join on file_id for the path). Stored instead of the path text since the redesign of 2026-12-17, so a row carries 4 bytes, not about 90.' AFTER platform;
ALTER TABLE {ns}.events DROP COLUMN source_file;
ALTER TABLE {ns}.events RENAME COLUMN source_row TO row_index;
ALTER TABLE {ns}.events ALTER COLUMN row_index COMMENT 'Row position in that file, from 0 (Parquet row index). With file_id, the exact raw row.';
ALTER TABLE {ns}.events ADD COLUMN raw_key BIGINT COMMENT 'The exact raw row as one number: file_id times 2^32 plus row_index. The reconciliation compares raw and curated rows on it.' AFTER row_index;
