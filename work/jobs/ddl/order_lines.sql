-- Curated order lines from the monthly order exports, one row per (order_id, line_no).
-- common/lake.ensure_table fills {ns} with str.format, so literal braces are written doubled.
CREATE TABLE IF NOT EXISTS {ns}.order_lines (
  order_id        STRING        COMMENT 'Order identifier as delivered (two letters, hyphen, seven digits). With line_no, unique in this table; an order is the set of its lines (there is no separate orders table).',
  line_no         INT           COMMENT 'Line number within the order, from 1. With order_id, the key Finance corrections use.',
  customer_id     STRING        COMMENT 'Customer identifier as text. Exports up to 2025-07-02 delivered an integer, stored unchanged; later exports deliver C plus 7 digits. Whether the two forms denote the same customers is unknown, so they are not merged (data_findings.md F-09, ASSUMPTIONS.md A9).',
  product_id      INT           COMMENT 'Product sold; the build counts values missing from products (0 in the profile).',
  quantity        INT           COMMENT 'Units on the line as delivered (always above 0 in the profile).',
  unit_price_ghs  DECIMAL(12,2) COMMENT 'Price per unit in cedis before any discount, as delivered. Equals the catalogue list price on every line except FREEGIFT giveaway lines, which are 0.',
  discount_ghs    DECIMAL(12,2) COMMENT 'Discount on the whole line in cedis, as exported; Finance corrections (step 4) replace it on the lines they name. Revenue net of discount for a line = quantity * unit_price_ghs - discount_ghs, as in the analyst script. Never above the line value in the profile.',
  promo_code      STRING        COMMENT 'Promotion the line was sold under, matching promotions.promo_code, or FREEGIFT for a giveaway item (not a promotion), or NULL. Any other code stops the build.',
  order_ts        TIMESTAMP     COMMENT 'When the order was placed, UTC: the earliest purchase event of the order in events, because app exports recorded some orders 60 minutes late (data_findings.md F-02). order_ts_rule says how it was set. Partition source: months(order_ts).',
  order_ts_raw    TIMESTAMP     COMMENT 'Order time exactly as the export delivered it (no time zone in the file; read as UTC, ASSUMPTIONS.md A7). Kept for audit of order_ts.',
  order_ts_rule   STRING        COMMENT 'How order_ts was set: PURCHASE_EVENT (export within 2 minutes of the purchase event), ORDER_TS_APP_PLUS_1H (app order placed 2025-03-01 to 2026-04-30, exported 60 minutes late), ORDER_TS_FALLBACK_RANGE (no purchase event; app order in that range, export time minus 1 hour) or ORDER_TS_RAW_NO_EVENT (no purchase event; export time kept).',
  channel         STRING        COMMENT 'Sales channel as delivered: app, web or whatsapp.',
  city            STRING        COMMENT 'Delivery city as delivered (Ghanaian cities plus Lagos, about 5% in every month).',
  status          STRING        COMMENT 'Line status from the newest export that holds the line: delivered, pending, cancelled or returned. Whether cancelled and returned lines count as revenue is decided in the promotion table (ADR), not here.',
  exported_at     TIMESTAMP     COMMENT 'When the export file holding this copy was produced. When a line was exported twice, the copy with the latest exported_at is kept (data_findings.md F-01).',
  schema_version  INT           COMMENT 'Export contract of the source file: 1 (customer_id integer, exports to 2025-07-02) or 2 (customer_id text, from 2025-08-02).',
  source_file     STRING        COMMENT 'Raw Parquet export file the row was read from.',
  source_row      BIGINT        COMMENT 'Row position in that file, from 0 (Parquet row index). With source_file, the exact raw row; the reconciliation anti joins use this pair.',
  loaded_run_id   STRING        COMMENT 'Pipeline run that wrote this row.',
  correction_reason STRING      COMMENT 'Why Finance corrected this line: their reason text exactly as written in finance_corrections.csv (also in corrections_applied.reason), set by the corrections step on the lines it corrects. NULL: the line was not corrected. Added 2026-12-16 (Phase 5) without rewriting the table; lines written before then read NULL until the corrections step next ran.'
)
USING iceberg
PARTITIONED BY (months(order_ts))
COMMENT 'Kloud Kart order lines 2024-10-01 to 2026-09-30 (UTC, end exclusive), one row per order line, newest export wins, order time taken from the purchase event. Every raw line not here is in rejects with a reason (REEXPORT_DUPLICATE, INVALID_VALUE, OUT_OF_HISTORY).'
TBLPROPERTIES ('format-version' = '2')
