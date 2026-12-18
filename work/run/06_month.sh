#!/usr/bin/env bash
set -euo pipefail
# 06_month.sh: reprocess one month on its own, after a full build exists. WRITES THE LAKE.
#
#   bash work/run/06_month.sh dev|history|scale_3.0x <YYYY-MM>
#
# Runs build_history.py --month: the gate on the month's read set only; events, order lines and
# corrections of that month replaced; the month reconciled; promotion tables rebuilt whole.
# Other months' files are not rewritten (work/tests/check_month_equals_rebuild.py).
source "$(dirname "$0")/_lib.sh"

need_dataset "${1:-}"
[[ ${2:-} =~ ^20[0-9]{2}-(0[1-9]|1[0-2])$ ]] || { log "ERROR: month must be YYYY-MM"; exit 2; }
no_spark_job
submit "month_$1_$2" "$JOBS/build_history.py" --dataset "$1" --month "$2"
