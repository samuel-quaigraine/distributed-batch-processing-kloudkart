-- Audit table of the promotion lift: every window looked at, used or skipped, with its measures.
-- common/lake.ensure_table fills {ns} with str.format, so literal braces are written doubled.
CREATE TABLE IF NOT EXISTS {ns}.promo_windows (
  promo_code                   STRING        COMMENT 'Promotion the window belongs to (promotions.promo_code).',
  window_kind                  STRING        COMMENT 'promotion (the promotion''s own window, weeks_before 0) or comparison (a candidate ordinary window).',
  weeks_before                 INT           COMMENT '0 for the promotion''s own window; 1 to 8 for the same clock window that many weeks earlier (same weekday, same hours).',
  window_start                 TIMESTAMP     COMMENT 'Window start, inclusive, UTC.',
  window_end                   TIMESTAMP     COMMENT 'Window end, exclusive, UTC. Same length as the promotion window.',
  used                         BOOLEAN       COMMENT 'True for the promotion window and for the comparison windows whose median is the comparison value in promo_performance (at most 4, the most recent clean ones).',
  skip_reason                  STRING        COMMENT 'Why a comparison window was not used, NULL when used: BEFORE_HISTORY (before 2024-10-01), LOW_TRAFFIC (day under 50% of its centred 15-day median of events), OTHER_PROMOTION (a promotion runs that day), BLACK_FRIDAY_WEEK (Monday before to Monday after a Black Friday), NOT_NEEDED (clean, but 4 more recent ones were found). decisions/ADR-002.',
  day_events                   BIGINT        COMMENT 'Events (all types, curated) on the window''s calendar day; NULL before the history.',
  day_median_15d               BIGINT        COMMENT 'Median events per day over the 15 days centred on the window''s day (fewer at the history edges), used by LOW_TRAFFIC; NULL before the history.',
  views                        BIGINT        COMMENT 'page_view events in the window whose product is in the promotion''s category (any category for ALL). NULL for a window not used.',
  cart_adds                    BIGINT        COMMENT 'cart_add events in the window, same category rule. NULL for a window not used.',
  purchases                    BIGINT        COMMENT 'purchase events in the window, same category rule. One purchase event is recorded per order line bought (checked on dev, PHASES.md step 3), so this counts lines, not orders. NULL for a window not used.',
  orders                       BIGINT        COMMENT 'Distinct orders with at least one delivered or pending line in the promotion''s category whose order_ts is in the window (decisions/ADR-001). NULL for a window not used.',
  net_revenue_ghs              DECIMAL(16,2) COMMENT 'Sum of quantity * unit_price_ghs - discount_ghs over delivered and pending lines in the category and window, in cedis, after Finance''s corrections (decisions/ADR-001). NULL for a window not used.',
  net_revenue_incl_returns_ghs DECIMAL(16,2) COMMENT 'As net_revenue_ghs with returned lines added back (the analyst script''s rule). Cancelled lines never count. NULL for a window not used.',
  pending_net_revenue_ghs      DECIMAL(16,2) COMMENT 'The pending lines'' part of net_revenue_ghs; net_revenue_ghs minus this is delivered only. NULL for a window not used.',
  discount_ghs                 DECIMAL(16,2) COMMENT 'Discount on the delivered and pending lines counted in net_revenue_ghs, in cedis. NULL for a window not used.',
  events_snapshot_id           BIGINT        COMMENT 'events snapshot the measures were computed from (query it with VERSION AS OF).',
  order_lines_snapshot_id      BIGINT        COMMENT 'order_lines snapshot the measures were computed from (after Finance''s corrections).',
  loaded_run_id                STRING        COMMENT 'Pipeline run that wrote this row.'
)
USING iceberg
COMMENT 'Every window behind the promotion lift: each promotion''s own window and its 8 candidate comparison windows, used or skipped with a reason, with the measures of each window used. promo_performance is computed from the used rows. Rules: decisions/ADR-001 (revenue), decisions/ADR-002 (windows).'
TBLPROPERTIES ('format-version' = '2')
