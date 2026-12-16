-- Migration (Phase 3 step 4, 2026-12-16): reject reason NO_CHANGE added (PHASES.md 4.11).
-- Metadata only. Run by steps/apply_corrections.sync_comments while either comment lacks
-- NO_CHANGE; the texts match rejects.sql and corrections_applied.sql, which create new tables
-- with them already. Both statements are safe to repeat.
ALTER TABLE {ns}.rejects ALTER COLUMN reason_code COMMENT 'Why the row was not kept, e.g. DUPLICATE_EVENT, REEXPORT_DUPLICATE, OUT_OF_HISTORY, INVALID_VALUE, NO_MATCHING_LINE, NO_CHANGE, REPEATED_CORRECTION. See data_findings.md.';
ALTER TABLE {ns}.corrections_applied SET TBLPROPERTIES ('comment' = 'Finance corrections applied to order_lines, one row per corrected line, with the discount before and after. Corrections not applied are in rejects (source corrections) with a reason: NO_MATCHING_LINE, NO_CHANGE, REPEATED_CORRECTION or INVALID_VALUE.');
