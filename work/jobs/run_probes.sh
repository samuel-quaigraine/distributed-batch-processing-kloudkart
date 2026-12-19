#!/usr/bin/env bash
# run_probes.sh: redesign probes P1 (write floor) and P4 (run-to-run variation), and the timed gate
# rebuilds of each redesign step, one run at a time.
#
# Usage (host, Git Bash, project root; spark service up; sleep off, lid open):
#   bash work/jobs/run_probes.sh p1     # WRITES lake.scratch.write_probe, then drops it
#   bash work/jobs/run_probes.sh p4     # WRITES month 2026-03 of lake.kk twice (same content each time)
#   bash work/jobs/run_probes.sh gate N [RUNS] # WRITES lake.kk: RUNS full rebuilds (default 3: 1 cold + 2 warm)
#                                       # for redesign gate N; RUNS=1 gives one attribution run
#   bash work/jobs/run_probes.sh check  # prints the run checklist only (read only)
#
# Run checklist, checked before every run and recorded in evidence/measurements.csv (notes column):
# no Spark job running; pinned limits 4 CPU / 6 GiB; other running containers (concurrent_load);
# Spark container CPU from docker stats; free space on the lake volume; Windows standby timeout.
# Before each timed run it waits for the Spark container to be idle (wait_idle).
# Each run's output goes to evidence/probe_<what>.log or evidence/gate<N>_rebuild_history_run<n>.log, ending with a HOST line (exit, wall seconds,
# start, limits). Edge cases: refuses if a Spark job runs, the limits differ, or a log exists (never
# overwrites a measurement); stops at the first failure.
set -euo pipefail
# Git Bash rewrites /home/... arguments into C:/... paths unless told not to (no-op elsewhere).
export MSYS2_ARG_CONV_EXCL='*' MSYS_NO_PATHCONV=1

root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"
J=/home/jovyan/work/jobs
T=/home/jovyan/work/probes
DS=history
TEST_MONTH=2026-03          # the month of the final series (runtime_report.md, "Final timed series")
CSV=evidence/measurements.csv

log() { printf '%s %s\n' "$(date -u +%FT%TZ)" "$*"; }
busy() { docker compose exec -T spark ps -eo args | grep -q "[S]parkSubmit"; }
limits() {
  docker inspect -f '{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}}' "$(docker compose ps -q spark)" \
    | awk '{printf "cpus=%g mem_gb=%g\n", $1 / 1e9, $2 / 1073741824}'
}
# Gate P started with the container at 22.65% and 28.10% CPU (the JVM of the run before was still
# winding down). A timed run now waits for IDLE_SAMPLES readings in a row under IDLE_CPU_PCT, and refuses
# after IDLE_WAIT_MAX_S rather than start on a busy container.
IDLE_CPU_PCT=5 IDLE_SAMPLES=3 IDLE_WAIT_MAX_S=300
wait_idle() {
  local quiet=0 t0 pct
  t0=$(date +%s)
  while (( quiet < IDLE_SAMPLES )); do
    (( $(date +%s) - t0 < IDLE_WAIT_MAX_S )) || { log "REFUSED: spark CPU not under ${IDLE_CPU_PCT}% for ${IDLE_SAMPLES} readings within ${IDLE_WAIT_MAX_S}s"; return 1; }
    pct=$(docker stats --no-stream --format '{{.CPUPerc}}' "$(docker compose ps -q spark)" | tr -d '%')
    if awk -v p="$pct" -v m="$IDLE_CPU_PCT" 'BEGIN {exit !(p < m)}'; then quiet=$((quiet + 1)); else quiet=0; fi
  done
  log "spark idle: ${IDLE_SAMPLES} readings under ${IDLE_CPU_PCT}% after $(( $(date +%s) - t0 ))s"
}
checklist() {   # prints one line of run conditions; fails if the run must not start
  busy && { log "REFUSED: a Spark job is running"; return 1; }
  [[ "$(limits)" == "cpus=4 mem_gb=6" ]] || { log "REFUSED: limits are $(limits), not cpus=4 mem_gb=6"; return 1; }
  local others cpu free standby
  others=$(docker ps --format '{{.Names}}' | { grep -v -e '-spark-1$' -e '^buildx_buildkit' || true; } | tr '\n' ' ')
  cpu=$(docker stats --no-stream --format '{{.CPUPerc}}' "$(docker compose ps -q spark)")
  free=$(docker compose exec -T spark df -h /home/jovyan/lake | awk 'NR==2 {print $4}')
  standby=$(powercfg /query SCHEME_CURRENT SUB_SLEEP STANDBYIDLE 2>/dev/null \
    | awk -F': ' '/Current AC Power Setting Index/ {print strtonum($2)}' || true)
  echo "concurrent_load=${others:-none} spark_cpu_idle=$cpu lake_free=$free standby_ac_s=${standby:-unknown}"
}
timed() {   # timed <log name> <run n> <scenario> <run kind> <script path in container> <args...>
  local name=$1 run_n=$2 scenario=$3 kind=$4 script=$5; shift 5
  local logfile="evidence/$name.log" cond t0 t1 rc
  [[ -e "$logfile" ]] && { log "REFUSED: $logfile exists"; exit 1; }
  wait_idle || exit 1
  cond=$(checklist) || exit 1
  log "START $name ($cond)"
  t0=$(date +%s)
  set +e
  docker compose exec -T spark spark-submit "$script" "$@" 2>&1 | tee "$logfile"
  rc=${PIPESTATUS[0]}
  set -e
  t1=$(date +%s)
  echo "HOST exit=$rc wall_seconds=$((t1 - t0)) start_utc=$(date -u -d @"$t0" +%FT%TZ) $(limits) $cond" | tee -a "$logfile"
  echo "$(date -u -d @"$t0" +%FT%TZ),redesign,$scenario,spark,$DS,1.0,4,6,$kind,$run_n,$((t1 - t0)),,,$rc,,$logfile,$cond" >> "$CSV"
  [[ $rc -eq 0 ]] || { log "STOP: $name failed"; exit "$rc"; }
}

case "${1:-}" in
  check) checklist; exit 0 ;;
  p1) timed probe_p1_write_floor 1 write_floor probe "$T/probe_write_floor.py" --dataset "$DS" ;;
  p4) for n in 1 2; do
        timed "probe_p4_month_${TEST_MONTH}_run$n" "$n" month_variation probe "$J/build_history.py" --dataset "$DS" --month "$TEST_MONTH"
      done ;;
  gate) [[ "${2:-}" =~ ^[1-6]$ && "${3:-3}" =~ ^[1-3]$ ]] || { echo "usage: $0 gate 1-6 [1-3]" >&2; exit 2; }
        for n in $(seq 1 "${3:-3}"); do
          kind=repeat; [[ $n -eq 1 ]] && kind=first
          timed "gate$2_rebuild_history_run$n" "$n" "rebuild_gate$2" "$kind" "$J/build_history.py" --dataset "$DS"
        done ;;
  *) echo "usage: $0 check|p1|p4|gate N [RUNS]" >&2; exit 2 ;;
esac
log "done $1"
