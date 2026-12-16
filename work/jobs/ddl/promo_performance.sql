-- The promotion lift Nana asked for: one row per promotion, its window against comparable ordinary windows.
-- Columns per measure follow one pattern: <m>, base_<m>, lift_<m>, lift_<m>_pct.
-- common/lake.ensure_table fills {ns} with str.format, so literal braces are written doubled.
CREATE TABLE IF NOT EXISTS {ns}.promo_performance (
  promo_code                     STRING        COMMENT 'Promotion code (promotions.promo_code). One row per promotion.',
  promo_name                     STRING        COMMENT 'Marketing name of the promotion.',
  category                       STRING        COMMENT 'Category the promotion targets, or ALL (Black Friday). Every measure counts this category only.',
  starts_at                      TIMESTAMP     COMMENT 'Promotion window start, inclusive, UTC.',
  ends_at                        TIMESTAMP     COMMENT 'Promotion window end, exclusive, UTC.',
  window_minutes                 INT           COMMENT 'Window length in minutes (120 for a flash sale, 1440 for Black Friday).',
  baseline_windows               INT           COMMENT 'Comparison windows used (0 to 4): the most recent clean same-weekday windows within 8 weeks (decisions/ADR-002). Under 4 when the 8 weeks hold fewer clean windows (near the history start); 0 means no comparison value and no lift.',
  views                          BIGINT        COMMENT 'Number of page_view events in the promotion window whose product is in its category (any category for ALL).',
  base_views                     DECIMAL(14,1) COMMENT 'Comparison value of views: exact median over the comparison windows used (mean of the middle two for an even count), rounded to 0.01; promo_windows lists the windows. NULL when baseline_windows is 0.',
  lift_views                     DECIMAL(14,1) COMMENT 'views minus base_views: what the promotion window had beyond a comparable ordinary window. NULL when baseline_windows is 0.',
  lift_views_pct                 DECIMAL(10,1) COMMENT 'lift_views as a percent of base_views, one decimal. NULL when base_views is 0 or NULL.',
  cart_adds                      BIGINT        COMMENT 'Number of cart_add events in the promotion window, same category rule.',
  base_cart_adds                 DECIMAL(14,1) COMMENT 'Comparison value of cart_adds: exact median over the comparison windows used (mean of the middle two for an even count), rounded to 0.01; promo_windows lists the windows. NULL when baseline_windows is 0.',
  lift_cart_adds                 DECIMAL(14,1) COMMENT 'cart_adds minus base_cart_adds: what the promotion window had beyond a comparable ordinary window. NULL when baseline_windows is 0.',
  lift_cart_adds_pct             DECIMAL(10,1) COMMENT 'lift_cart_adds as a percent of base_cart_adds, one decimal. NULL when base_cart_adds is 0 or NULL.',
  purchases                      BIGINT        COMMENT 'Number of purchase events in the promotion window, same category rule (one per order line bought, so it counts lines).',
  base_purchases                 DECIMAL(14,1) COMMENT 'Comparison value of purchases: exact median over the comparison windows used (mean of the middle two for an even count), rounded to 0.01; promo_windows lists the windows. NULL when baseline_windows is 0.',
  lift_purchases                 DECIMAL(14,1) COMMENT 'purchases minus base_purchases: what the promotion window had beyond a comparable ordinary window. NULL when baseline_windows is 0.',
  lift_purchases_pct             DECIMAL(10,1) COMMENT 'lift_purchases as a percent of base_purchases, one decimal. NULL when base_purchases is 0 or NULL.',
  orders                         BIGINT        COMMENT 'Distinct orders with a delivered or pending line in the category whose order_ts is in the window (decisions/ADR-001).',
  base_orders                    DECIMAL(14,1) COMMENT 'Comparison value of orders: exact median over the comparison windows used (mean of the middle two for an even count), rounded to 0.01; promo_windows lists the windows. NULL when baseline_windows is 0.',
  lift_orders                    DECIMAL(14,1) COMMENT 'orders minus base_orders: what the promotion window had beyond a comparable ordinary window. NULL when baseline_windows is 0.',
  lift_orders_pct                DECIMAL(10,1) COMMENT 'lift_orders as a percent of base_orders, one decimal. NULL when base_orders is 0 or NULL.',
  net_revenue_ghs                DECIMAL(16,2) COMMENT 'Revenue net of discount in cedis: quantity * unit_price_ghs - discount_ghs over delivered and pending lines in the category and window, after Finance''s corrections (decisions/ADR-001).',
  base_net_revenue_ghs           DECIMAL(16,2) COMMENT 'Comparison value of net_revenue_ghs: exact median over the comparison windows used (mean of the middle two for an even count), rounded to 0.01; promo_windows lists the windows. NULL when baseline_windows is 0.',
  lift_net_revenue_ghs           DECIMAL(16,2) COMMENT 'net_revenue_ghs minus base_net_revenue_ghs: what the promotion window had beyond a comparable ordinary window. NULL when baseline_windows is 0.',
  lift_net_revenue_ghs_pct       DECIMAL(10,1) COMMENT 'lift_net_revenue_ghs as a percent of base_net_revenue_ghs, one decimal. NULL when base_net_revenue_ghs is 0 or NULL.',
  net_revenue_incl_returns_ghs   DECIMAL(16,2) COMMENT 'Promotion window net revenue with returned lines added back (the analyst script''s rule; decisions/ADR-001). Comparison windows: promo_windows.',
  pending_net_revenue_ghs        DECIMAL(16,2) COMMENT 'The pending lines'' part of net_revenue_ghs in the promotion window; net_revenue_ghs minus this is delivered only.',
  discount_ghs                   DECIMAL(16,2) COMMENT 'Discount on the lines counted in net_revenue_ghs in the promotion window, in cedis.',
  coded_lines                    BIGINT        COMMENT 'Delivered and pending order lines carrying this promotion''s code, wherever their order_ts falls. FREEGIFT is not a promotion and is never counted.',
  coded_net_revenue_ghs          DECIMAL(16,2) COMMENT 'Net revenue of the coded lines, in cedis.',
  coded_discount_ghs             DECIMAL(16,2) COMMENT 'Discount given on the coded lines, in cedis: what the promotion cost in discounts, after Finance''s corrections.',
  coded_lines_outside_window     BIGINT        COMMENT 'Coded lines whose order_ts (purchase event time) is outside the promotion window. Typically a purchase clicked seconds before the start and recorded inside the window (decisions/ADR-002, alternative D). They are not in the window measures.',
  events_snapshot_id             BIGINT        COMMENT 'events snapshot the table was computed from (query it with VERSION AS OF).',
  order_lines_snapshot_id        BIGINT        COMMENT 'order_lines snapshot the table was computed from (after Finance''s corrections).',
  loaded_run_id                  STRING        COMMENT 'Pipeline run that wrote this row.'
)
USING iceberg
COMMENT 'Kloud Kart promotion performance, one row per promotion: views, cart adds, purchases, orders and revenue net of discount in its window against the median of up to 4 comparable ordinary windows (same weekday and hours, in the 8 weeks before, skipping other promotion days, Black Friday week and low-traffic days), with the lift in units and percent. Counted by event time and in the promotion''s category; revenue counts delivered and pending lines. Rules: decisions/ADR-001, decisions/ADR-002; the windows behind each row are in promo_windows.'
TBLPROPERTIES ('format-version' = '2')
