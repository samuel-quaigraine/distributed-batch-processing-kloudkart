#!/usr/bin/env bash
set -euo pipefail
# pipeline.sh: from generated exports to the business answer, one dataset, in order. WRITES THE LAKE.
#
#   bash work/run/pipeline.sh dev|history|scale_3.0x
#
# Assumes 00_start.sh and 01_generate.sh have run. Stages, each stopping the chain if it fails:
#   tests -> 04 full rebuild -> 05 reconciliation page -> 07 promotion tables (improvement)
#   -> 08 maintenance dry run -> 10 business answer.
# Profiling (02), the baselines (03, 09), a month reprocess (06) and real maintenance (08 without
# --dry-run) are separate decisions and are not run here.
source "$(dirname "$0")/_lib.sh"

need_dataset "${1:-}"
ds=$1; here=$(dirname "$0")
bash "$here/tests.sh"
bash "$here/04_build_history.sh" "$ds"
build_log=$(ls -t work/logs/run_build_history_"$ds"_*.log | head -1)
bash "$here/05_reconcile_report.sh" "$ds" "$build_log"
bash "$here/07_promo_tables.sh" "$ds" --dry-run
submit "promo_net_effect_write_$ds" "$JOBS/build_promo_net_effect.py" --dataset "$ds"
bash "$here/08_maintain.sh" "$ds" --dry-run
bash "$here/10_answer.sh" "$ds"
log "DONE pipeline $ds"
