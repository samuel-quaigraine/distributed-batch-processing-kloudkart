-- Curated product catalogue. Rebuilt whole on every run (1,200 rows).
CREATE TABLE IF NOT EXISTS {ns}.products (
  product_id      INT           COMMENT 'Product key, as in reference/products.parquet. Unique (checked on every load).',
  product_name    STRING        COMMENT 'Product name as delivered. No further definition in the source documents.',
  category        STRING        COMMENT 'Product category. Promotions target one category or ALL; events and order lines take their category from here.',
  subcategory     STRING        COMMENT 'Subcategory as delivered. No further definition in the source documents.',
  brand           STRING        COMMENT 'Brand as delivered. No further definition in the source documents.',
  list_price_ghs  DECIMAL(12,2) COMMENT 'List price in Ghana cedis, before any promotion discount.',
  launched_on     DATE          COMMENT 'Date the product went on sale (the generator sells no product before this date).',
  source_file     STRING        COMMENT 'Raw file this row was read from.',
  loaded_run_id   STRING        COMMENT 'Pipeline run that wrote this row (build_history.py run id).'
)
USING iceberg
COMMENT 'Kloud Kart product catalogue, one row per product, from reference/products.parquet. Cleaned once; reloaded whole on each build.'
TBLPROPERTIES ('format-version' = '2')
