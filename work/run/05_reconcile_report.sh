#!/usr/bin/env bash
set -euo pipefail
# 05_reconcile_report.sh: the row reconciliation as one HTML page (read only).
#
#   bash work/run/05_reconcile_report.sh dev|history|scale_3.0x <full rebuild log>
#   e.g. bash work/run/05_reconcile_report.sh history evidence/final2_rebuild_history_run1.log
#
# Reads {ns}.reconciliation and the build log; writes work/reports/reconcile_report_<dataset>.html
# (the submitted copy is reports/reconcile_report.html). Writes nothing to the lake.
# Only ./work is mounted in the container, so a log outside work/ is copied to work/logs/ first.
source "$(dirname "$0")/_lib.sh"

need_dataset "${1:-}"
[[ -f ${2:-} ]] || { log "ERROR: give the full rebuild log as the second argument"; exit 2; }
build_log=$2
if [[ $build_log != work/* ]]; then
  mkdir -p work/logs
  cp "$build_log" "work/logs/$(basename "$build_log")"
  build_log="work/logs/$(basename "$build_log")"
fi
no_spark_job
submit "reconcile_report_$1" "$JOBS/reconcile_report.py" --dataset "$1" --log "/home/jovyan/$build_log"
