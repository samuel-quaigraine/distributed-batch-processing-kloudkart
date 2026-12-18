#!/usr/bin/env bash
set -euo pipefail
# 03_baseline_pandas.sh: run Adwoa's Pandas script, unchanged, on the 2 CPU / 2 GB "laptop" (Phase 2).
#
#   bash work/run/03_baseline_pandas.sh <dataset> <scale> <first|repeat> <run number>
#   e.g. bash work/run/03_baseline_pandas.sh history 1.0 first 1
#
# Thin wrapper over work/jobs/measure_laptop_run.sh analyst: records wall time, peak memory, the
# exit code (137 = killed out of memory) and any OOM kill in evidence/measurements.csv.
# Never raise the 2 GB limit for a reported number (lab rule 1).
source "$(dirname "$0")/_lib.sh"

[[ $# -eq 4 ]] || { log "ERROR: usage: 03_baseline_pandas.sh <dataset> <scale> <first|repeat> <n>"; exit 2; }
no_spark_job
bash work/jobs/measure_laptop_run.sh analyst "$@"
