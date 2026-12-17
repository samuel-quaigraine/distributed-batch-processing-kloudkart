-- Curated clickstream, both storefront platforms in one shape, one row per event_id.
CREATE TABLE IF NOT EXISTS {ns}.events (
  event_id        STRING    COMMENT 'Event identifier as delivered. Unique in this table (repeats rejected as DUPLICATE_EVENT). Old platform: one letter plus digits; new: two letters plus digits, so the two never collide.',
  session_id      STRING    COMMENT 'Browsing session identifier as delivered. Its format differs between platforms (old: one letter plus digits; new: letter, hyphen, digits).',
  customer_id     STRING    COMMENT 'Customer identifier as text, so it has the same type as order_lines.customer_id. Delivered as an integer on both platforms and stored unchanged (no prefix added). Old platform: NULL means a guest browser (never NULL on purchase events). New platform: never NULL; how it marks guests is not documented and unknown. Whether these values denote the same people as the order exports'' C-prefixed ids is unknown (data_findings.md F-09).',
  product_id      INT       COMMENT 'Product viewed, added or bought; every value exists in products. NULL exactly on search events.',
  event_type      STRING    COMMENT 'Funnel step in one vocabulary for both platforms: page_view, cart_add, search, purchase, wishlist. New-platform view and add_to_cart are stored as page_view and cart_add (F-04). Any other name stops the build.',
  event_type_raw  STRING    COMMENT 'Event name exactly as the platform delivered it, kept for audit of the mapping into event_type.',
  event_ts        TIMESTAMP COMMENT 'When the event happened, UTC. Old platform delivered it without a time zone; it is read as UTC because Ghana is UTC+0 all year and both platforms peak at 20:00 (ASSUMPTIONS.md A7). Partition source: months(event_ts) for data written before 2026-12-16; days(event_ts) for data written after (Phase 5 partition evolution, no rewrite of older files).',
  price_pesewas   BIGINT    COMMENT 'Price shown with the event, in pesewas (1/100 cedi), after any promotion discount. Old platform price_ghs times 100, rounded (no old price has more than 2 decimals). NULL on search events. 0 on some events, meaning unknown (data_findings.md, Could not verify).',
  device          STRING    COMMENT 'Device class: android, ios, mobile_web or desktop.',
  city            STRING    COMMENT 'City of the shopper as delivered by the platform.',
  referrer        STRING    COMMENT 'Traffic source as delivered (e.g. direct, google, whatsapp).',
  order_id        STRING    COMMENT 'Order placed by this event; set on purchase events only, and every value exists in the order exports.',
  app_version     STRING    COMMENT 'Mobile app version. New platform only, and only for android and ios; NULL for browsers and for every old-platform event.',
  platform        STRING    COMMENT 'Storefront platform that recorded the event, from the raw folder layout: old (year=/month= folders, up to 2025-07-12) or new (ingest_date= folders, from 2025-07-13).',
  file_id         INT       COMMENT 'Raw Parquet file the row was read from, as its number in source_files (join on file_id for the path). Stored instead of the path text since the redesign of 2026-12-17, so a row carries 4 bytes, not about 90.',
  row_index       BIGINT    COMMENT 'Row position in that file, from 0 (Parquet row index). With file_id, the exact raw row.',
  raw_key         BIGINT    COMMENT 'The exact raw row as one number: file_id times 2^32 plus row_index. The reconciliation compares raw and curated rows on it.',
  loaded_run_id   STRING    COMMENT 'Pipeline run that wrote this row.'
)
USING iceberg
PARTITIONED BY (months(event_ts))
COMMENT 'Kloud Kart clickstream 2024-10-01 to 2026-09-30 (UTC, end exclusive), both platforms in one vocabulary and price unit, one row per event. Every raw event not here is in rejects with a reason (DUPLICATE_EVENT, OUT_OF_HISTORY).'
TBLPROPERTIES ('format-version' = '2')
