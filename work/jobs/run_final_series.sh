#!/usr/bin/env bash
# run_final_series.sh: the final timed series on the history (PHASES.md 4.r4, 4.d2, 4.d3).
#
# Usage (host, Git Bash, project root; spark service up; quiet laptop, sleep and hibernate off):
#   bash work/jobs/run_final_series.sh
#   SERIES=final2 REBUILDS=3 MONTH_RUNS=3 bash work/jobs/run_final_series.sh   # a later series, own logs
#
# Order, one run at a time so no run competes with another for CPU or disk:
#   1. full rebuild of the history, run 1 (first) and runs 2-4 (repeats); WRITES lake.kk.
#      Run 4's result is the submitted table.
#   2. check_month_equals_rebuild.py capture-baseline and capture-pre (read only, not timed)
#   3. month TEST_MONTH alone, run 1 (first) and runs 2-4 (repeats); WRITES that month of lake.kk
#   4. check_month_equals_rebuild.py compare: the month equals the rebuild, other months untouched
# Each timed run's output goes to evidence/final_<what>_run<N>.log, ending with a HOST line: exit
# code, wall seconds (host clock, start to end of spark-submit), start time and the container's
# pinned limits read from docker inspect. The checks go to evidence/final_month_check.log.
# Edge cases: refuses to start if a Spark job is running, if the container's limits are not
# 4 CPU / 6 GiB, or if any log of this series exists (never overwrites a measurement); stops at the
# first failed run or check (a failed rebuild makes the month runs meaningless).
set -euo pipefail
# Git Bash rewrites /home/... arguments into C:/... paths unless told not to (no-op elsewhere).
export MSYS2_ARG_CONV_EXCL='*' MSYS_NO_PATHCONV=1

root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"
J=/home/jovyan/work/jobs
T=/home/jovyan/work/tests
DS=history
TEST_MONTH=2026-03    # the month timed before tuning (evidence/phase4_month_history_2026-03_run*.log)
SERIES=${SERIES:-final}           # log name prefix; the redesign series is final2 (redesign plan: 1 cold + 2 warm)
REBUILDS=${REBUILDS:-4}           # first run plus repeats (.claude/skills/measure-run/SKILL.md:16)
MONTH_RUNS=${MONTH_RUNS:-4}
[[ $SERIES =~ ^[a-z0-9_]+$ && $REBUILDS =~ ^[1-9]$ && $MONTH_RUNS =~ ^[1-9]$ ]] \
  || { echo "usage: SERIES=[a-z0-9_]+ REBUILDS=1-9 MONTH_RUNS=1-9" >&2; exit 2; }
CHECK_LOG=evidence/${SERIES}_month_check.log

log() { printf '%s %s\n' "$(date -u +%FT%TZ)" "$*"; }

busy() { docker compose exec -T spark ps -eo args | grep -q "[S]parkSubmit"; }

limits() {   # prints "cpus=<n> mem_gb=<n>" from the running spark container
  local id
  id=$(docker compose ps -q spark)
  docker inspect -f '{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}}' "$id" \
    | awk '{printf "cpus=%g mem_gb=%g\n", $1 / 1e9, $2 / 1073741824}'
}

timed_run() {   # timed_run <log name> <args to build_history.py...>
  local name=$1; shift
  local logfile="evidence/$name.log" t0 t1 rc
  log "START $name: build_history.py $*"
  t0=$(date +%s)
  set +e
  docker compose exec -T spark spark-submit "$J/build_history.py" "$@" 2>&1 | tee "$logfile"
  rc=${PIPESTATUS[0]}
  set -e
  t1=$(date +%s)
  echo "HOST exit=$rc wall_seconds=$((t1 - t0)) start_utc=$(date -u -d @"$t0" +%FT%TZ) $(limits)" | tee -a "$logfile"
  log "END $name exit=$rc wall=$((t1 - t0)) s"
  [[ $rc -eq 0 ]] || { log "STOP: $name failed"; exit "$rc"; }
}

check() {   # check <mode> [args]: one check_month_equals_rebuild.py call, appended to CHECK_LOG
  local rc
  log "CHECK $*" | tee -a "$CHECK_LOG"
  set +e
  docker compose exec -T spark spark-submit "$T/check_month_equals_rebuild.py" "$@" --dataset "$DS" 2>&1 \
    | grep -E '^(OK|FAIL|PASS|BASELINE|PRE|COMPARE|GROUPS|FILES|MAIN|TAG|RECONCILE)|FAILURES|Error' \
    | grep -v CATALOG_NOT_FOUND | tee -a "$CHECK_LOG"
  rc=${PIPESTATUS[0]}
  set -e
  [[ $rc -eq 0 ]] || { log "STOP: check $* exit=$rc" | tee -a "$CHECK_LOG"; exit "$rc"; }
}

# Refuse before anything runs.
busy && { log "ERROR: a Spark job is already running in the container; not starting"; exit 1; }
[[ $(limits) == "cpus=4 mem_gb=6" ]] || { log "ERROR: spark limits are '$(limits)', not cpus=4 mem_gb=6"; exit 1; }
for f in "$CHECK_LOG" evidence/"${SERIES}"_rebuild_history_run*.log "evidence/${SERIES}_month_history_${TEST_MONTH}"_run*.log; do
  [[ ! -e $f ]] || { log "ERROR: $f exists; this series never overwrites a measurement"; exit 1; }
done

log "series $SERIES start, $REBUILDS rebuilds and $MONTH_RUNS month runs, $(limits)"
for ((n = 1; n <= REBUILDS; n++)); do
  timed_run "${SERIES}_rebuild_history_run$n" --dataset "$DS"
done
check capture-baseline
check capture-pre
for ((n = 1; n <= MONTH_RUNS; n++)); do
  timed_run "${SERIES}_month_history_${TEST_MONTH}_run$n" --dataset "$DS" --month "$TEST_MONTH"
done
check compare --month "$TEST_MONTH"
log "series done"
