#!/usr/bin/env bash
set -euo pipefail
# 04_build_history.sh: the full rebuild of the curated history. WRITES THE LAKE.
#
#   bash work/run/04_build_history.sh dev|history|scale_3.0x [--deep-reconcile]
#
# Runs work/jobs/build_history.py: schema gate, source files, reference, events, order lines,
# Finance's corrections, reconciliation, promotion tables (PIPELINE.md, "The full rebuild").
# Any gate mismatch or unbalanced reconciliation fails the run with a non-zero exit.
# Timed runs for the report use work/jobs/run_final_series.sh instead (repeats, host clock).
source "$(dirname "$0")/_lib.sh"

need_dataset "${1:-}"
ds=$1; shift
no_spark_job
submit "build_history_$ds" "$JOBS/build_history.py" --dataset "$ds" "$@"
