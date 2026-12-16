#!/usr/bin/env bash
# run_before_series.sh: the Phase 4 "before tuning" measurement series, in one go (PHASES.md 4e).
#
# Usage (host, Git Bash, project root; the spark service must be up):
#   export MSYS2_ARG_CONV_EXCL='*'; export MSYS_NO_PATHCONV=1
#   bash work/jobs/run_before_series.sh
#
# Order, one run at a time so no run competes with another for CPU or disk:
#   1. DuckDB at 3x, repeats 3-5 (laptop container, 2 CPU / 2 GB), via measure_laptop_run.sh
#   2. Spark full rebuild of the history, runs 2 and 3 (4 CPU / 6 GB); WRITES lake.kk
#   3. Spark month 2026-03 and 2025-11, three runs each (4 CPU / 6 GB); WRITES that month of lake.kk
# Each Spark run's output goes to evidence/phase4_<what>_run<N>.log with its exit code and wall
# seconds (host clock, start to end of spark-submit). DuckDB rows go to evidence/measurements.csv.
# Edge cases: stops at the first failed run (a failed rebuild leaves the month runs meaningless);
# refuses to start if a Spark job is already running in the container.
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"
J=/home/jovyan/work/jobs
DS=history
MONTHS=(2026-03 2025-11)        # the two months measured in Phase 3 (PHASES.md step 6)

log() { printf '%s %s\n' "$(date -u +%FT%TZ)" "$*"; }

if docker compose exec -T spark pgrep -f "spark-submit|SparkSubmit" >/dev/null 2>&1; then
  log "ERROR: a Spark job is already running in the container; not starting"; exit 1
fi

spark_run() {   # spark_run <log name> <args to build_history.py...>
  local name=$1; shift
  local logfile="evidence/$name.log" t0 t1 rc
  log "START $name: build_history.py $*"
  t0=$(date +%s)
  set +e
  docker compose exec -T spark spark-submit "$J/build_history.py" "$@" 2>&1 | tee "$logfile"
  rc=${PIPESTATUS[0]}
  set -e
  t1=$(date +%s)
  echo "HOST exit=$rc wall_seconds=$((t1 - t0)) start_utc=$(date -u -d @"$t0" +%FT%TZ) cpus=4 mem_gb=6" | tee -a "$logfile"
  log "END $name exit=$rc wall=$((t1 - t0)) s"
  [[ $rc -eq 0 ]] || { log "STOP: $name failed"; exit "$rc"; }
}

log "series start"
for n in 3 4 5; do
  bash work/jobs/measure_laptop_run.sh duckdb scale_3.0x 3.0 repeat "$n" \
    || { rc=$?; log "STOP: duckdb 3x repeat $n exit=$rc"; exit "$rc"; }
done
for n in 2 3; do
  spark_run "phase4_full_rebuild_history_run$n" --dataset "$DS"
done
for m in "${MONTHS[@]}"; do
  for n in 1 2 3; do
    spark_run "phase4_month_history_${m}_run$n" --dataset "$DS" --month "$m"
  done
done
log "series done"
