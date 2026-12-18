#!/usr/bin/env bash
set -euo pipefail
# tests.sh: the crafted-row checks that need no lake (exit 0 = all pass).
#
#   bash work/run/tests.sh
#
# Each check builds its own rows in memory (check_compaction_keeps_old_spec uses a throwaway catalog
# under work/scratch, never the lake). Checks that read a built lake take --dataset and are run on
# their own (PIPELINE.md, "Tests"). Runs every check, then fails if any failed.
source "$(dirname "$0")/_lib.sh"

CHECKS=(check_classify_events check_classify_order_lines check_classify_corrections check_merge_corrections
        check_promo_performance check_promo_net_effect check_file_numbers check_file_fingerprints
        check_maintain_tables check_compaction_keeps_old_spec check_replicate_history
        check_build_order check_gate_report_on_failure)
no_spark_job
failed=()
for c in "${CHECKS[@]}"; do
  submit "test_$c" "$TESTS/$c.py" >/dev/null || failed+=("$c")
done
if (( ${#failed[@]} )); then log "FAIL ${#failed[@]} of ${#CHECKS[@]}: ${failed[*]}"; exit 1; fi
log "PASS ${#CHECKS[@]} of ${#CHECKS[@]}"
