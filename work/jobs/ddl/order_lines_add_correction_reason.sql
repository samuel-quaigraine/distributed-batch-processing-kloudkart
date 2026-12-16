-- Migration (Phase 5, decision 5.1, 2026-12-16): Finance wants every corrected line to say why.
-- Metadata only: Iceberg adds the column without rewriting data files; existing lines read NULL
-- until the corrections MERGE next runs (no backfill). The column's COMMENT is order_lines.sql's,
-- applied by common.lake.sync_column_comments right after, so the text lives in one place.
-- Run by steps.change_request.add_correction_reason when {ns}.order_lines has no such column.
ALTER TABLE {ns}.order_lines ADD COLUMNS (correction_reason STRING)
