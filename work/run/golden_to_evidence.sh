#!/usr/bin/env bash
set -euo pipefail
# golden_to_evidence.sh: copy a golden snapshot from work/reports/golden/ to evidence/golden/ (host only).
#
#   bash work/run/golden_to_evidence.sh dev|history
#
# work/tests/golden_snapshot.py writes the golden inside the container, where evidence/ is not mounted.
# This copies both files of one dataset to evidence/golden/ and refuses to overwrite either: the golden
# is taken once, and the copy in evidence/ is the one check_golden's results are judged against.
source "$(dirname "$0")/_lib.sh"

need_dataset "${1:-}"
ds=$1
mkdir -p evidence/golden
for name in "$ds.json" "${ds}_promo_performance.json"; do
  src="work/reports/golden/$name" dst="evidence/golden/$name"
  [[ -f $src ]] || { log "ERROR: $src missing; run work/tests/golden_snapshot.py --dataset $ds first"; exit 1; }
  [[ -e $dst ]] && { log "REFUSED: $dst exists; the golden is taken once"; exit 1; }
done
for name in "$ds.json" "${ds}_promo_performance.json"; do
  cp -p "work/reports/golden/$name" "evidence/golden/$name"
  log "copied work/reports/golden/$name -> evidence/golden/$name"
done
