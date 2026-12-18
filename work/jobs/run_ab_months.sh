#!/usr/bin/env bash
# run_ab_months.sh: back-to-back timed A/B pairs of a single-month reprocess or a full rebuild, old code
# (a git ref, before a fix) against new code (HEAD), for the Phase 4 one-fix-at-a-time method (INC-002).
#
# Usage (host, Git Bash, project root; spark service up; quiet laptop, sleep off, standalone window):
#   bash work/jobs/run_ab_months.sh <label> <old git ref> <month YYYY-MM | full> <pairs> [dataset]
#   e.g. bash work/jobs/run_ab_months.sh fix1 57016ac 2026-03 3            (history month)
#        bash work/jobs/run_ab_months.sh fix2a 6ee5130 full 1 dev          (dev full rebuild, 4.d1)
#
# Why pairs, in alternating order: laptop speed drifts (INC-002), so each old run sits next to a new
# run, and the order flips each pair (old,new / new,old / ...) so drift does not favour one side.
# Old code: `git archive <ref> work/jobs` extracted to work/scratch/ab/<sha>/ (ignored by git); its
# job logs go to that copy's own work/logs, its reports to work/reports like the new code's.
# Writes evidence/phase4_<label>_ab_<month>_<old|new>_p<k>.log, each ending with a HOST line (exit,
# wall seconds on the host clock, start time, git sha, cpus=4 mem_gb=6). WRITES the dataset's namespace
# (default history = lake.kk): month <month>, or every table for "full". Correctness of each side is
# proved separately (reconciliation in every run, check_month_equals_rebuild.py, the fix's own tests).
# Edge cases: refuses if a Spark job is running, if any of its logs exist (never overwrites a
# measurement), or if work/jobs has uncommitted changes (the new side must be a commit). Stops at the
# first failed run, with that run's exit code.
set -euo pipefail
# Git Bash rewrites /home/... arguments into C:/... paths unless told not to (no-op elsewhere).
export MSYS2_ARG_CONV_EXCL='*' MSYS_NO_PATHCONV=1

[[ ($# -eq 4 || $# -eq 5) && $3 =~ ^([0-9]{4}-[0-9]{2}|full)$ && $4 =~ ^[1-9]$ ]] || { sed -n '5,8p' "$0" >&2; exit 2; }
label=$1 old_ref=$2 month=$3 pairs=$4 dataset=${5:-history}
[[ $dataset =~ ^(history|dev|scale_3\.0x)$ ]] || { echo "unknown dataset $dataset" >&2; exit 2; }
[[ $label =~ ^[A-Za-z0-9_-]+$ ]] || { echo "label must be letters, digits, _ or -" >&2; exit 2; }
scope=(--month "$month"); [[ $month == full ]] && scope=()
root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"

log() { printf '%s %s\n' "$(date -u +%FT%TZ)" "$*"; }

old_sha=$(git rev-parse --short "$old_ref^{commit}")
new_sha=$(git rev-parse --short HEAD)
[[ -z $(git status --porcelain -- work/jobs) ]] || { log "ERROR: work/jobs has uncommitted changes"; exit 1; }
[[ $old_sha != "$new_sha" ]] || { log "ERROR: old ref is HEAD; nothing to compare"; exit 1; }
for k in $(seq 1 "$pairs"); do
  for side in old new; do
    f="evidence/phase4_${label}_ab_${month}_${side}_p$k.log"
    [[ ! -e $f ]] || { log "ERROR: $f exists; pick another label"; exit 1; }
  done
done
if docker compose exec -T spark pgrep -f "spark-submit|SparkSubmit" >/dev/null 2>&1; then
  log "ERROR: a Spark job is already running in the container; not starting"; exit 1
fi

old_dir="work/scratch/ab/$old_sha"   # holds work/jobs of the old ref; /home/jovyan/work is ./work
if [[ ! -d $old_dir/work/jobs ]]; then   # extract beside it, then move: a failed copy is never reused
  rm -rf "$old_dir.tmp" && mkdir -p "$old_dir.tmp"
  git archive "$old_sha" work/jobs | tar -x -C "$old_dir.tmp"
  rm -rf "$old_dir" && mv "$old_dir.tmp" "$old_dir"
fi

run_side() {  # run_side <old|new> <pair number>
  local side=$1 k=$2 jobs sha logfile t0 t1 rc
  if [[ $side == old ]]; then jobs="/home/jovyan/$old_dir/work/jobs"; sha=$old_sha   # container path
  else jobs=/home/jovyan/work/jobs; sha=$new_sha; fi
  logfile="evidence/phase4_${label}_ab_${month}_${side}_p$k.log"
  log "START pair $k $side ($sha) $dataset $month"
  t0=$(date +%s)
  set +e
  docker compose exec -T spark spark-submit "$jobs/build_history.py" --dataset "$dataset" "${scope[@]}" 2>&1 \
    | tee "$logfile"
  rc=${PIPESTATUS[0]}
  set -e
  t1=$(date +%s)
  echo "HOST exit=$rc wall_seconds=$((t1 - t0)) start_utc=$(date -u -d @"$t0" +%FT%TZ) side=$side git=$sha cpus=4 mem_gb=6" \
    | tee -a "$logfile"
  log "END pair $k $side exit=$rc wall=$((t1 - t0)) s"
  return "$rc"
}

log "A/B $label $dataset $month: old $old_sha vs new $new_sha, $pairs pair(s)"
for k in $(seq 1 "$pairs"); do
  if (( k % 2 == 1 )); then order=(old new); else order=(new old); fi
  for side in "${order[@]}"; do
    run_side "$side" "$k"
  done
done
log "A/B $label done"
grep -h "^HOST" evidence/phase4_"${label}"_ab_"${month}"_*_p*.log
