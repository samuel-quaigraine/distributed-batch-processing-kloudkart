#!/usr/bin/env bash
# Drill 1: stop a full rebuild part way through its write to a curated table, the way a crash would.
#
#   bash work/jobs/drill_kill_midwrite.sh [dataset] [table] [delay_s]     # defaults: dev events 2
#
# Starts build_history.py --dataset <dataset> in the Spark container, waits until the run's first
# new data file appears under lake/warehouse/<ns>/<table>/data (so the write has begun, and has not
# been committed: Iceberg commits after every file is written), waits <delay_s> more, then sends
# SIGKILL to the Spark JVM: no shutdown hook, no cleanup, like an out-of-memory kill or a power cut.
# Records UTC times, the files written before the kill and the job's exit status.
# Output: evidence/drill1_<dataset>_killed_run.log (the job), evidence/drill1_<dataset>_kill.txt (this script).
# Refuses to start if a Spark job is already running or the outputs exist (no overwrite of evidence).
# Edge cases: if the job ends or no file appears within TIMEOUT_S, it stops and exits 1 without a kill
# claim; the table history (tools/table_history.py) is the judge of what was committed, not this log.
set -euo pipefail
export MSYS2_ARG_CONV_EXCL='*' MSYS_NO_PATHCONV=1

DS=${1:-dev}
TABLE=${2:-events}
DELAY_S=${3:-2}
TIMEOUT_S=900
declare -A NS=([dev]=kk_dev [history]=kk)
[[ -n ${NS[$DS]:-} && $TABLE =~ ^[a-z_]+$ && $DELAY_S =~ ^[0-9]+$ ]] || { echo "usage: $0 [dev|history] [table] [delay_s]" >&2; exit 2; }
DATA_DIR=/home/jovyan/lake/warehouse/${NS[$DS]}/$TABLE/data
JOB_LOG=evidence/drill1_${DS}_killed_run.log
OUT=evidence/drill1_${DS}_kill.txt
dc() { docker compose exec -T spark "$@"; }
now() { date -u +%Y-%m-%dT%H:%M:%SZ; }

[[ -e $JOB_LOG || -e $OUT ]] && { echo "refusing: $JOB_LOG or $OUT exists" >&2; exit 2; }
[[ $(dc sh -c 'ps aux | grep -c "[S]parkSubmit" || true') == 0 ]] || { echo "refusing: a Spark job is running" >&2; exit 2; }

dc sh -c 'touch /tmp/drill1_marker'
echo "$(now) START build_history.py --dataset $DS; watching $DATA_DIR" | tee "$OUT"
dc spark-submit /home/jovyan/work/jobs/build_history.py --dataset "$DS" > "$JOB_LOG" 2>&1 &
JOB=$!

new_files() { dc sh -c "find '$DATA_DIR' -newer /tmp/drill1_marker -name '*.parquet' 2>/dev/null | wc -l"; }
waited=0
until [[ $(new_files) -gt 0 ]]; do
  kill -0 "$JOB" 2>/dev/null || { echo "$(now) job ended before writing $TABLE; no kill" | tee -a "$OUT"; exit 1; }
  (( waited++ < TIMEOUT_S )) || { echo "$(now) no $TABLE file after ${TIMEOUT_S}s; no kill" | tee -a "$OUT"; exit 1; }
  sleep 1
done
echo "$(now) first new $TABLE data file seen; killing in ${DELAY_S}s" | tee -a "$OUT"
sleep "$DELAY_S"
dc pkill -9 -f org.apache.spark.deploy.SparkSubmit
echo "$(now) KILL sent (SIGKILL to the Spark JVM); $TABLE data files written since start: $(new_files)" | tee -a "$OUT"
rc=0; wait "$JOB" || rc=$?
echo "$(now) job exit=$rc (137 = killed by SIGKILL)" | tee -a "$OUT"
echo "$(now) Spark or build processes left in the container: $(dc sh -c 'ps aux | grep -c "[b]uild_history\|[S]parkSubmit" || true')" | tee -a "$OUT"
grep -E "START|END|FAIL" "$JOB_LOG" | grep build_history | tail -4 | tee -a "$OUT" || true
