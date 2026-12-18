#!/usr/bin/env bash
# run_conf_ab.sh: back-to-back timed A/B pairs of the SAME code under two Spark settings (Phase 7, item B1).
#
# Usage (host, Git Bash, project root; spark service up; quiet laptop, sleep off):
#   bash work/jobs/run_conf_ab.sh <label> <dataset> <month YYYY-MM | full> <pairs> <conf A> <conf B>
#   conf: "default" (spark-defaults.conf and the job's own settings only) or key=value[,key=value...]
#   e.g. bash work/jobs/run_conf_ab.sh sp64  dev full 3 default spark.sql.shuffle.partitions=64
#        bash work/jobs/run_conf_ab.sh aqeoff dev full 3 default spark.sql.adaptive.enabled=false
#        bash work/jobs/run_conf_ab.sh sp64m history 2026-03 2 default spark.sql.shuffle.partitions=64
#
# Why: the rubric asks for tuning of partitions, shuffle and adaptive execution as measured before/after
# steps. Spark 4.1.2's defaults are spark.sql.shuffle.partitions=200 and spark.sql.adaptive.enabled=true
# (with partition coalescing); neither was varied before (ADR-006). Settings go in with spark-submit
# --conf, so both sides run the identical commit and only the setting differs.
# Pairs alternate the order (A,B / B,A / ...) so laptop drift (INC-002) does not favour one side.
# Writes evidence/phase7_conf_<label>_<month>_<A|B>_p<k>.log, each ending with a HOST line (exit, wall
# seconds on the host clock, start time, the conf, git sha, cpus=4 mem_gb=6). WRITES the dataset's
# namespace: month <month>, or every table for "full". Every run reconciles itself; a failed run stops
# the series with its exit code. Stage metrics: work/jobs/tools/eventlog_stages.py on each run's event log.
# Edge cases: refuses if a Spark job is running, if any of its logs exist (never overwrites a
# measurement), if work/jobs has uncommitted changes, or if a conf is not key=value pairs.
set -euo pipefail
# Git Bash rewrites /home/... arguments into C:/... paths unless told not to (no-op elsewhere).
export MSYS2_ARG_CONV_EXCL='*' MSYS_NO_PATHCONV=1

[[ $# -eq 6 && $3 =~ ^([0-9]{4}-[0-9]{2}|full)$ && $4 =~ ^[1-9]$ ]] || { sed -n '5,9p' "$0" >&2; exit 2; }
label=$1 dataset=$2 month=$3 pairs=$4 conf_a=$5 conf_b=$6
[[ $dataset =~ ^(history|dev|scale_3\.0x)$ ]] || { echo "unknown dataset $dataset" >&2; exit 2; }
[[ $label =~ ^[A-Za-z0-9_-]+$ ]] || { echo "label must be letters, digits, _ or -" >&2; exit 2; }
conf_re='^(default|spark\.[A-Za-z0-9_.]+=[A-Za-z0-9_.]+(,spark\.[A-Za-z0-9_.]+=[A-Za-z0-9_.]+)*)$'
[[ $conf_a =~ $conf_re && $conf_b =~ $conf_re ]] || { echo "conf must be default or spark.key=value[,...]" >&2; exit 2; }
[[ $conf_a != "$conf_b" ]] || { echo "conf A and conf B are the same" >&2; exit 2; }
scope=(--month "$month"); [[ $month == full ]] && scope=()
root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"

log() { printf '%s %s\n' "$(date -u +%FT%TZ)" "$*"; }

sha=$(git rev-parse --short HEAD)
[[ -z $(git status --porcelain -- work/jobs) ]] || { log "ERROR: work/jobs has uncommitted changes"; exit 1; }
for k in $(seq 1 "$pairs"); do
  for side in A B; do
    f="evidence/phase7_conf_${label}_${month}_${side}_p$k.log"
    [[ ! -e $f ]] || { log "ERROR: $f exists; pick another label"; exit 1; }
  done
done
if docker compose exec -T spark pgrep -f "spark-submit|SparkSubmit" >/dev/null 2>&1; then
  log "ERROR: a Spark job is already running in the container; not starting"; exit 1
fi

conf_args() {  # conf_args <conf>: print one --conf key=value per line
  [[ $1 == default ]] && return 0
  tr ',' '\n' <<< "$1" | while IFS= read -r kv; do printf -- '--conf\n%s\n' "$kv"; done
}

run_side() {  # run_side <A|B> <pair number>
  local side=$1 k=$2 conf logfile t0 t1 rc
  local -a extra=()
  if [[ $side == A ]]; then conf=$conf_a; else conf=$conf_b; fi
  mapfile -t extra < <(conf_args "$conf")
  logfile="evidence/phase7_conf_${label}_${month}_${side}_p$k.log"
  log "START pair $k side $side ($conf) $dataset $month"
  t0=$(date +%s)
  rc=0
  docker compose exec -T spark spark-submit "${extra[@]}" /home/jovyan/work/jobs/build_history.py \
    --dataset "$dataset" "${scope[@]}" 2>&1 | tee "$logfile" || rc=${PIPESTATUS[0]}
  t1=$(date +%s)
  echo "HOST exit=$rc wall_seconds=$((t1 - t0)) start_utc=$(date -u -d @"$t0" +%FT%TZ) side=$side conf=$conf git=$sha cpus=4 mem_gb=6" \
    | tee -a "$logfile"
  log "END pair $k side $side exit=$rc wall=$((t1 - t0)) s"
  return "$rc"
}

log "conf A/B $label $dataset $month at $sha: A=$conf_a B=$conf_b, $pairs pair(s)"
for k in $(seq 1 "$pairs"); do
  if (( k % 2 == 1 )); then order=(A B); else order=(B A); fi
  for side in "${order[@]}"; do
    run_side "$side" "$k"
  done
done
log "DONE conf A/B $label"
