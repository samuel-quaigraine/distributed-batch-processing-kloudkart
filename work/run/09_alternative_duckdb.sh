#!/usr/bin/env bash
set -euo pipefail
# 09_alternative_duckdb.sh: the single-machine competitor on the 2 CPU / 2 GB "laptop" (ADR-005).
#
#   bash work/run/09_alternative_duckdb.sh install
#   bash work/run/09_alternative_duckdb.sh <dataset> <scale> <first|repeat> <run number>
#   e.g. bash work/run/09_alternative_duckdb.sh history 1.0 repeat 1
#
# install: DuckDB (pinned in work/requirements-alt.txt) into the git-ignored work/.alt-libs.
# A run: work/jobs/measure_laptop_run.sh duckdb, recorded in evidence/measurements.csv. A timing
# counts only where work/tests/check_duckdb_equals_spark.py shows the same table as Spark.
source "$(dirname "$0")/_lib.sh"

if [[ ${1:-} == install ]]; then
  docker compose exec -T spark pip install --no-cache-dir --target /home/jovyan/work/.alt-libs -r /home/jovyan/work/requirements-alt.txt
  exit 0
fi
[[ $# -eq 4 ]] || { log "ERROR: usage: 09_alternative_duckdb.sh install | <dataset> <scale> <first|repeat> <n>"; exit 2; }
no_spark_job
bash work/jobs/measure_laptop_run.sh duckdb "$@"
