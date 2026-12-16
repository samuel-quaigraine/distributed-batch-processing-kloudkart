-- Migration (Phase 5, decision 5.3, 2026-12-16): Adwoa's questions move to the last 90 days by day.
-- Partition evolution, metadata only: data files already written keep the month spec; new writes
-- (a month reprocess, a full rebuild) are partitioned by day. Existing data is not rewritten (the
-- layout experiment found no gain for the 90-day query: runtime_report.md, layout experiments).
-- Run by steps.change_request.partition_events_by_day while events is partitioned by month.
ALTER TABLE {ns}.events REPLACE PARTITION FIELD months(event_ts) WITH days(event_ts)
