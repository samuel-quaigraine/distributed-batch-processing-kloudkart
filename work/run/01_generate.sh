#!/usr/bin/env bash
set -euo pipefail
# 01_generate.sh: generate the raw exports for the cohort in .env (README, "Generate the history").
#
#   bash work/run/01_generate.sh dev        # scale 0.02, a few minutes
#   bash work/run/01_generate.sh history    # the full two years, 20-40 minutes
#
# Writes /home/jovyan/data/<dataset> in the kk-data volume. The generator refuses a folder that is
# not empty, so a rerun never overwrites raw exports (lab rule 4: raw exports are evidence).
# The 3x copy is made from the history by work/jobs/tools/replicate_history.py, not here.
source "$(dirname "$0")/_lib.sh"

case "${1:-}" in
  dev)     scale_arg="--scale 0.02" ;;
  history) scale_arg="" ;;
  *) log "ERROR: usage: 01_generate.sh dev|history"; exit 2 ;;
esac
log "START generate $1"
docker compose exec -T spark bash -c "python /home/jovyan/tools/generate_history.py --cohort \"\$COHORT\" --out /home/jovyan/data/$1 $scale_arg"
log "END generate $1"
