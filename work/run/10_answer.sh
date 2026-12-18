#!/usr/bin/env bash
set -euo pipefail
# 10_answer.sh: the business answer and the tables' own state, read only.
#
#   bash work/run/10_answer.sh dev|history|scale_3.0x
#
# 1. work/jobs/tools/promo_answer.py: totals, by kind and category, every promotion ranked by lift.
# 2. work/jobs/tools/table_history.py: each table's current snapshot, last 4 snapshots, tags, and
#    unreferenced files (what a killed write leaves). Writes nothing to the lake.
source "$(dirname "$0")/_lib.sh"

need_dataset "${1:-}"
no_spark_job
submit "promo_answer_$1" "$JOBS/tools/promo_answer.py" --dataset "$1"
submit "table_history_$1" "$JOBS/tools/table_history.py" --dataset "$1" --last 4
