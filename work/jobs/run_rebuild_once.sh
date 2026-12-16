#!/usr/bin/env bash
# run_rebuild_once.sh: one timed full rebuild of the history, logged the same way as
# run_before_series.sh (PHASES.md 4e; added for the clean run 4 after run 2 ran on an overloaded laptop).
#
# Usage (host, Git Bash, project root; spark service up; quiet laptop, sleep off):
#   export MSYS2_ARG_CONV_EXCL='*'; export MSYS_NO_PATHCONV=1
#   bash work/jobs/run_rebuild_once.sh <run number>
#
# Writes evidence/phase4_full_rebuild_history_run<N>.log, ending with a HOST line: exit code, wall
# seconds (host clock, start to end of spark-submit), start time, cpus=4 mem_gb=6. WRITES lake.kk.
# Edge cases: refuses to start if a Spark job is already running, or if the log for run N exists
# (never overwrites a measurement); exits with spark-submit's exit code.
set -euo pipefail

[[ $# -eq 1 && $1 =~ ^[0-9]+$ ]] || { sed -n '5,7p' "$0" >&2; exit 2; }
n=$1
root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"
logfile="evidence/phase4_full_rebuild_history_run$n.log"

log() { printf '%s %s\n' "$(date -u +%FT%TZ)" "$*"; }

[[ ! -e $logfile ]] || { log "ERROR: $logfile exists; pick another run number"; exit 1; }
if docker compose exec -T spark pgrep -f "spark-submit|SparkSubmit" >/dev/null 2>&1; then
  log "ERROR: a Spark job is already running in the container; not starting"; exit 1
fi

log "START full rebuild run $n"
t0=$(date +%s)
set +e
docker compose exec -T spark spark-submit /home/jovyan/work/jobs/build_history.py --dataset history 2>&1 | tee "$logfile"
rc=${PIPESTATUS[0]}
set -e
t1=$(date +%s)
echo "HOST exit=$rc wall_seconds=$((t1 - t0)) start_utc=$(date -u -d @"$t0" +%FT%TZ) cpus=4 mem_gb=6" | tee -a "$logfile"
log "END full rebuild run $n exit=$rc wall=$((t1 - t0)) s"
exit "$rc"
