-- Audit trail of Finance's corrections: one row per correction applied to order_lines.
-- common/lake.ensure_table fills {ns} with str.format, so literal braces are written doubled.
CREATE TABLE IF NOT EXISTS {ns}.corrections_applied (
  order_id             STRING        COMMENT 'Order of the corrected line; with line_no, the key into order_lines.',
  line_no              INT           COMMENT 'Line number of the corrected line within the order.',
  discount_before_ghs  DECIMAL(12,2) COMMENT 'order_lines.discount_ghs before the correction, in cedis (the value at tag before_corrections).',
  discount_after_ghs   DECIMAL(12,2) COMMENT 'Discount Finance says the line should carry (correct_discount_ghs), in cedis; it replaces the old value (ASSUMPTIONS.md A8).',
  discount_change_ghs  DECIMAL(12,2) COMMENT 'discount_after_ghs minus discount_before_ghs: the discount the correction adds, so the fall in net revenue for the line.',
  reason               STRING        COMMENT 'Reason text exactly as Finance wrote it in finance_corrections.csv.',
  raised_on            DATE          COMMENT 'Date Finance raised the correction, as delivered.',
  source_file          STRING        COMMENT 'Raw corrections file the row was read from.',
  source_row           BIGINT        COMMENT 'Data row of that file, from 0, in file order. With source_file, the exact raw row; the reconciliation anti joins use this pair.',
  before_snapshot_id   BIGINT        COMMENT 'order_lines snapshot before the corrections (also tagged before_corrections); query it with VERSION AS OF.',
  after_snapshot_id    BIGINT        COMMENT 'order_lines snapshot written by the corrections MERGE.',
  applied_run_id       STRING        COMMENT 'Pipeline run that applied the correction.'
)
USING iceberg
COMMENT 'Finance corrections applied to order_lines, one row per corrected line, with the discount before and after. Corrections not applied are in rejects (source corrections) with a reason: NO_MATCHING_LINE, NO_CHANGE, REPEATED_CORRECTION or INVALID_VALUE.'
TBLPROPERTIES ('format-version' = '2')
