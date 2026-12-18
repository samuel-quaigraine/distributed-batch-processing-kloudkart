#!/usr/bin/env bash
# rehearse_rollback.sh: rehearse runbook section 6 on dev, end to end (Phase 7, B3). WRITES lake.kk_dev.
#
#   bash work/jobs/rehearse_rollback.sh [month]      # default month 2026-02; dev only
#
# Steps, each stopping the rehearsal if it fails:
#   1 golden check of dev (must PASS: the starting state is the known-good one)
#   2 capture every table's snapshot, schema and spec (tools/rollback_rehearsal.py capture; read only)
#   3 a month run on dev: the run whose writes are rolled back (build_history.py --month)
#   4 roll back every table that run wrote (tools/rollback_rehearsal.py rollback): each table must be at
#     its captured snapshot, with its schema and spec unchanged
#   5 golden check again: content equals the known-good state
#   6 table history: snapshots after the rollback (tools/table_history.py --last 3)
# Writes evidence/phase7_rollback_rehearsal_dev.log (refuses to overwrite it). Refuses if a Spark job runs.
set -euo pipefail
# Git Bash rewrites /home/... arguments into C:/... paths unless told not to (no-op elsewhere).
export MSYS2_ARG_CONV_EXCL='*' MSYS_NO_PATHCONV=1

month=${1:-2026-02}
[[ $month =~ ^20[0-9]{2}-(0[1-9]|1[0-2])$ ]] || { echo "month must be YYYY-MM" >&2; exit 2; }
root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"
out=evidence/phase7_rollback_rehearsal_dev.log
[[ ! -e $out ]] || { echo "$out exists; not overwriting a rehearsal record" >&2; exit 1; }

log() { printf '%s %s\n' "$(date -u +%FT%TZ)" "$*" | tee -a "$out"; }
submit() { docker compose exec -T spark spark-submit "$@" 2>&1 | tee -a "$out"; return "${PIPESTATUS[0]}"; }

if docker compose exec -T spark pgrep -f "spark-submit|SparkSubmit" >/dev/null 2>&1; then
  echo "a Spark job is already running in the container; not starting" >&2; exit 1
fi
log "START rollback rehearsal on dev, month $month (4 CPU / 6 GB), git $(git rev-parse --short HEAD)"
log "STEP 1 golden check before";  submit /home/jovyan/work/tests/check_golden.py --dataset dev
log "STEP 2 capture";              submit /home/jovyan/work/jobs/tools/rollback_rehearsal.py --dataset dev capture
log "STEP 3 month run $month";     submit /home/jovyan/work/jobs/build_history.py --dataset dev --month "$month"
log "STEP 4 rollback";             submit /home/jovyan/work/jobs/tools/rollback_rehearsal.py --dataset dev rollback
log "STEP 5 golden check after";   submit /home/jovyan/work/tests/check_golden.py --dataset dev
log "STEP 6 table history";        submit /home/jovyan/work/jobs/tools/table_history.py --dataset dev --last 3
log "DONE rollback rehearsal: every step exited 0"
