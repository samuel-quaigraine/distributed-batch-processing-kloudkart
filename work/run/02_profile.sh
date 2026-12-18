#!/usr/bin/env bash
set -euo pipefail
# 02_profile.sh: profile every raw export before any pipeline code reads it (Phase 1).
#
#   bash work/run/02_profile.sh dev|history|scale_3.0x
#
# Runs work/jobs/profiling/run_profile.py (read only on the data; writes
# work/reports/profile_<dataset>.json), then, for the history, renders reports/profile_report.html.
# Writes nothing to the lake. The full history takes about 37 minutes at 4 CPU / 6 GB (CLAIMS.md).
source "$(dirname "$0")/_lib.sh"

need_dataset "${1:-}"
no_spark_job
submit "profile_$1" "$JOBS/profiling/run_profile.py" --dataset "$1"
if [[ $1 == history ]]; then
  log "START profile page"
  python work/jobs/profiling/build_profile_report.py
fi
