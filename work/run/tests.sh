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

# Discovered, not listed: every work/tests/check_*.py says on its first line "# suite: no-lake" or
# "# suite: lake". A check with neither stops the run, so a new check cannot be silently left out.
unmarked=()
CHECKS=()
for f in work/tests/check_*.py; do
  case $(head -n 1 "$f") in
    "# suite: no-lake"*) CHECKS+=("$(basename "$f" .py)") ;;
    "# suite: lake"*) ;;
    *) unmarked+=("$f") ;;
  esac
done
if (( ${#unmarked[@]} )); then log "ERROR: no '# suite:' first line in: ${unmarked[*]}"; exit 2; fi
if (( ! ${#CHECKS[@]} )); then log "ERROR: no no-lake checks found under work/tests"; exit 2; fi
no_spark_job
failed=()
for c in "${CHECKS[@]}"; do
  submit "test_$c" "$TESTS/$c.py" >/dev/null || failed+=("$c")
done
if (( ${#failed[@]} )); then log "FAIL ${#failed[@]} of ${#CHECKS[@]}: ${failed[*]}"; exit 1; fi
log "PASS ${#CHECKS[@]} of ${#CHECKS[@]}"
