-- The improvement beyond the brief: does each promotion's gain survive outside its 2-hour window?
-- Rules: work/jobs/steps/promo_net_effect.py (PHASES.md 7.i1), improvement.md.
-- common/lake.ensure_table fills {ns} with str.format, so literal braces are written doubled.
CREATE TABLE IF NOT EXISTS {ns}.promo_net_effect (
  promo_code                   STRING        COMMENT 'Promotion code (promotions.promo_code). One row per promotion.',
  category                     STRING        COMMENT 'Category the promotion targets, or ALL. Every figure counts this category only (ALL: every category).',
  sale_day                     DATE          COMMENT 'Calendar day (UTC) of the promotion window start. The span is the day before, this day and the 3 days after.',
  span_status                  STRING        COMMENT 'OK; OUTSIDE_HISTORY (a span day is outside 2024-10-01..2026-09-30); OTHER_PROMOTION_NEAR (another promotion of the same category or ALL starts within the span); NO_COMPARISON (no clean comparison span). Lifts, kept_pct and break_even_margin_pct are filled only for OK.',
  comparison_spans             INT           COMMENT 'Comparison spans used: the 5-day spans around the comparison windows the lift used (promo_windows.used), minus those outside the history or holding another promotion of the same category or ALL.',
  net_day_before_ghs           DECIMAL(16,2) COMMENT 'Net revenue (quantity * unit_price_ghs - discount_ghs, delivered and pending lines, by order_ts day) in the category on the day before the sale day, in cedis.',
  base_net_day_before_ghs      DECIMAL(16,2) COMMENT 'Median of net_day_before_ghs over the comparison spans. NULL when comparison_spans is 0.',
  lift_day_before_ghs          DECIMAL(16,2) COMMENT 'net_day_before_ghs minus base_net_day_before_ghs. Below 0 suggests shoppers waited for the sale. NULL unless span_status is OK.',
  net_sale_day_ghs             DECIMAL(16,2) COMMENT 'Net revenue in the category over the whole sale day (includes the promotion window), in cedis.',
  base_net_sale_day_ghs        DECIMAL(16,2) COMMENT 'Median of net_sale_day_ghs over the comparison spans. NULL when comparison_spans is 0.',
  lift_sale_day_ghs            DECIMAL(16,2) COMMENT 'net_sale_day_ghs minus base_net_sale_day_ghs. NULL unless span_status is OK.',
  net_3_days_after_ghs         DECIMAL(16,2) COMMENT 'Net revenue in the category over the 3 days after the sale day, in cedis.',
  base_net_3_days_after_ghs    DECIMAL(16,2) COMMENT 'Median of net_3_days_after_ghs over the comparison spans. NULL when comparison_spans is 0.',
  lift_3_days_after_ghs        DECIMAL(16,2) COMMENT 'net_3_days_after_ghs minus base_net_3_days_after_ghs. Below 0 suggests the sale pulled purchases forward. NULL unless span_status is OK.',
  net_5_days_ghs               DECIMAL(16,2) COMMENT 'Net revenue in the category over the whole 5-day span, in cedis.',
  base_net_5_days_ghs          DECIMAL(16,2) COMMENT 'Median of the comparison spans'' 5-day totals (not the sum of the three period medians). NULL when comparison_spans is 0.',
  lift_5_days_ghs              DECIMAL(16,2) COMMENT 'net_5_days_ghs minus base_net_5_days_ghs: the gain that survives once the days around the sale are counted. NULL unless span_status is OK.',
  window_lift_ghs              DECIMAL(16,2) COMMENT 'The window lift in net revenue from promo_performance.lift_net_revenue_ghs, repeated here for comparison.',
  kept_pct                     DECIMAL(10,1) COMMENT 'lift_5_days_ghs as a percent of window_lift_ghs: 100 means the whole window gain survives the 5 days; under 100, part of it was moved from the days around. NULL unless span_status is OK and window_lift_ghs is not 0.',
  discount_5_days_ghs          DECIMAL(16,2) COMMENT 'Discount given in the category over the 5-day span, in cedis, after Finance''s corrections.',
  base_discount_5_days_ghs     DECIMAL(16,2) COMMENT 'Median of the comparison spans'' 5-day discount. NULL when comparison_spans is 0.',
  gross_5_days_ghs             DECIMAL(16,2) COMMENT 'Sales before discount (quantity * unit_price_ghs) in the category over the 5-day span, in cedis.',
  base_gross_5_days_ghs        DECIMAL(16,2) COMMENT 'Median of the comparison spans'' 5-day sales before discount. NULL when comparison_spans is 0.',
  break_even_margin_pct        DECIMAL(10,1) COMMENT 'Extra discount divided by extra sales before discount over the 5 days, in percent: if the cost of goods is a fixed share of the list price, the promotion added profit when the gross margin on these goods is above this. Cost data is not in the history, so the margin itself is unknown. NULL unless span_status is OK and extra sales are above 0.',
  order_lines_snapshot_id      BIGINT        COMMENT 'order_lines snapshot the figures were computed from: the same one promo_windows used (after Finance''s corrections).',
  promo_windows_snapshot_id    BIGINT        COMMENT 'promo_windows snapshot whose used windows define the spans.',
  loaded_run_id                STRING        COMMENT 'Pipeline run that wrote this row.'
)
USING iceberg
COMMENT 'Does each promotion''s gain survive outside its window? One row per promotion: net revenue of its category on the day before, the sale day, the 3 days after and the 5 days together, against the median of the same spans around its comparison windows, with the share of the window gain kept and the break-even margin. Improvement beyond the brief (improvement.md); rules in work/jobs/steps/promo_net_effect.py.'
TBLPROPERTIES ('format-version' = '2')
