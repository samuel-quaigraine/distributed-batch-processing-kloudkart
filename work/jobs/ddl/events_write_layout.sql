-- Redesign STEP 3 (2026-12-17): the job clusters events by day itself (one shuffle that also removes
-- duplicates), so Iceberg must not add its own shuffle before the write, and each task writes the
-- several days it holds through open files in parallel (fanout) instead of sorting by day first.
-- Metadata only; applied on every run, so it is a no-op once set.
ALTER TABLE {ns}.events SET TBLPROPERTIES (
  'write.distribution-mode' = 'none',
  'write.spark.fanout.enabled' = 'true'
);
