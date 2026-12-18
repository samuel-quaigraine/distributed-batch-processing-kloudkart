#!/usr/bin/env bash
set -euo pipefail
# 07_promo_tables.sh: rebuild the promotion tables from the curated tables, without reloading raw data.
#
#   bash work/run/07_promo_tables.sh dev|history|scale_3.0x [--dry-run]
#
# 1. work/jobs/build_promo_performance.py: promo_windows and promo_performance. WRITES THE LAKE,
#    so it is skipped with --dry-run.
# 2. work/jobs/build_promo_net_effect.py: the improvement, promo_net_effect (WRITES THE LAKE unless
#    --dry-run, which computes and checks it and writes only work/reports/promo_net_effect_<ds>.json).
# A full rebuild (04) already builds step 1; run this after a change to the lift rules.
source "$(dirname "$0")/_lib.sh"

need_dataset "${1:-}"
ds=$1; dry=${2:-}
only_dry_run "$dry"
no_spark_job
if [[ -z $dry ]]; then
  submit "promo_performance_$ds" "$JOBS/build_promo_performance.py" --dataset "$ds"
fi
submit "promo_net_effect_$ds" "$JOBS/build_promo_net_effect.py" --dataset "$ds" ${dry:+"$dry"}
