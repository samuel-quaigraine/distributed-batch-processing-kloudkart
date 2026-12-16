-- Curated promotion calendar. Rebuilt whole on every run (74 rows).
CREATE TABLE IF NOT EXISTS {ns}.promotions (
  promo_code       STRING    COMMENT 'Promotion code, as on order lines (promo_code). Unique (checked on every load).',
  promo_name       STRING    COMMENT 'Marketing name of the promotion.',
  category         STRING    COMMENT 'Product category the promotion targets, or ALL for a store-wide promotion (Black Friday).',
  hero_product_id  INT       COMMENT 'Product the promotion features (the generator steers promotion orders toward it). Not validated against products.',
  discount_pct     INT       COMMENT 'Advertised discount in percent.',
  starts_at        TIMESTAMP COMMENT 'Window start, inclusive. Marketing local time; Ghana is UTC all year with no daylight saving, so this is also UTC.',
  ends_at          TIMESTAMP COMMENT 'Window end, exclusive. Same time basis as starts_at.',
  window_minutes   INT       COMMENT 'ends_at minus starts_at, in minutes (120 for flash sales, 1440 for Black Friday).',
  source_file      STRING    COMMENT 'Raw file this row was read from.',
  source_row       BIGINT    COMMENT 'Data row number in the raw CSV, from 0, in file order.',
  loaded_run_id    STRING    COMMENT 'Pipeline run that wrote this row.'
)
USING iceberg
COMMENT 'Kloud Kart promotion calendar from marketing (reference/promotions.csv), one row per promotion, windows as timestamps [starts_at, ends_at).'
TBLPROPERTIES ('format-version' = '2')
