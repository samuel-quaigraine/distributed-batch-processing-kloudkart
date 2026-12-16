#!/usr/bin/env bash
# measure_laptop_run.sh: time one run of a promo-report script on the 2 GB / 2 CPU
# "laptop" (the compose `pandas` service) and record exit code and peak memory.
#
# Usage (host, Git Bash, project root):
#   export MSYS2_ARG_CONV_EXCL='*'; export MSYS_NO_PATHCONV=1
#   bash work/jobs/measure_laptop_run.sh <engine> <dataset> <scale> <run_type> <run_n>
#     engine    analyst      Adwoa's analyst_promo_report.py, unchanged (read-only mount)
#               alternative  work/jobs/baseline_alternative.py (our rewrite)
#               duckdb       work/jobs/baseline_duckdb.py (like-for-like, 1500MB / 2 threads)
#     dataset   folder under /home/jovyan/data (history, dev, scale_0.25, ...)
#     scale     the --scale it was generated with (1.0 for history)
#     run_type  first | repeat
#     run_n     1, 2, 3 ...
#
# What it measures (inside the container, so the pinned limits apply):
#   seconds    wall clock from just before python starts to just after it exits
#   cgroup_peak_mib  /sys/fs/cgroup/memory.peak: the container's peak, which also counts
#              reclaimable file cache, so it overstates the script's own use
#   max_rss_mib      the script's own peak resident memory (ru_maxrss via
#              peak_rss_launcher.py), valid for killed runs too; the launcher's own
#              memory is logged as LAUNCHER_RSS_MIB
#   oom_kills  oom_kill count from /sys/fs/cgroup/memory.events
#   exit_code  python's exit status (137 = killed by the kernel for running out of memory)
# The wrapper bash survives a kill of python, so peak and kill count are read after it.
# A host-side `docker stats` poll (1 s) is kept beside the log as a cross-check.
#
# Writes: evidence/phase<2 or 4>_<engine>_<dataset>_r<run_n>.log, evidence/..._stats.csv,
#         one row appended to evidence/measurements.csv, the report CSV under work/reports/.
# Edge cases: unknown engine or missing args -> usage error, exit 2; a failed run still
# records its row (that is the measurement); the script's own exit code is the run's exit.
set -euo pipefail

usage() { sed -n '4,14p' "$0" >&2; exit 2; }
[[ $# -eq 5 ]] || usage
engine=$1 dataset=$2 scale=$3 run_type=$4 run_n=$5

case "$engine" in
  analyst)     script=/home/jovyan/baseline/analyst_promo_report.py phase=2 extra_args="" ;;
  alternative) script=/home/jovyan/work/jobs/baseline_alternative.py phase=2 extra_args="" ;;
  # 1500MB leaves room under the 2 GiB limit for Python and pyarrow; DuckDB spills past it.
  duckdb)      script=/home/jovyan/work/jobs/baseline_duckdb.py phase=4 extra_args="--memory-limit 1500MB --threads 2" ;;
  *) usage ;;
esac
[[ $run_type == first || $run_type == repeat ]] || usage

root=$(cd "$(dirname "$0")/../.." && pwd)
evidence="$root/evidence"
tag="phase${phase}_${engine}_${dataset}_r${run_n}"
log="$evidence/$tag.log"
stats_csv="$evidence/${tag}_stats.csv"
measurements="$evidence/measurements.csv"
container="kk-laptop-$engine-$dataset-r$run_n"
out="/home/jovyan/work/reports/promo_baseline_${engine}_${dataset}.csv"

log() { printf '%s %s\n' "$(date -u +%FT%TZ)" "$*" | tee -a "$log"; }

# Runs inside the container. Prints KEY=value lines the host parses afterwards.
inner=$(cat <<'EOF'
set -u
echo "limits cpu.max=$(cat /sys/fs/cgroup/cpu.max) memory.max=$(cat /sys/fs/cgroup/memory.max) swap.max=$(cat /sys/fs/cgroup/memory.swap.max)"
echo "script_sha256_before=$(sha256sum "$SCRIPT" | cut -d' ' -f1)"
echo "python=$(python --version 2>&1) pandas=$(python -c 'import pandas; print(pandas.__version__)') pyarrow=$(python -c 'import pyarrow; print(pyarrow.__version__)')"
echo "duckdb=$(PYTHONPATH=/home/jovyan/work/.alt-libs python -c 'import duckdb; print(duckdb.__version__)' 2>/dev/null || echo not-installed)"
t0=$(date +%s.%N)
rc=0
python /home/jovyan/work/jobs/peak_rss_launcher.py "$SCRIPT" \
  --data "/home/jovyan/data/$DATASET" --out "$OUT" $EXTRA_ARGS || rc=$?  # word-split on purpose
t1=$(date +%s.%N)
echo "script_sha256_after=$(sha256sum "$SCRIPT" | cut -d' ' -f1)"
echo "EXIT_CODE=$rc"
echo "SECONDS_WALL=$(python -c "print(round($t1 - $t0, 1))")"
echo "PEAK_MIB=$(( $(cat /sys/fs/cgroup/memory.peak) / 1048576 ))"
echo "OOM_KILLS=$(awk '$1=="oom_kill"{print $2}' /sys/fs/cgroup/memory.events)"
exit "$rc"
EOF
)

poll_stats() {
  echo "utc,mem_usage,cpu_perc" > "$stats_csv"
  # Bounded: at most 4 h of 1 s samples; no measured run is expected to come near it.
  local i
  for ((i = 0; i < 14400; i++)); do
    docker stats --no-stream --format '{{.MemUsage}},{{.CPUPerc}}' "$container" 2>/dev/null \
      | sed "s/^/$(date -u +%FT%TZ),/" >> "$stats_csv" || true
    sleep 1
  done
}

mkdir -p "$evidence" "$root/work/reports"
: > "$log"
log "start engine=$engine dataset=$dataset scale=$scale run_type=$run_type run_n=$run_n"
poll_stats & poller=$!
trap 'kill "$poller" 2>/dev/null || true' EXIT

# Compose finds docker-compose.yml and .env in the project root. Passing a Git Bash path
# (/c/Users/...) with MSYS_NO_PATHCONV=1 set would reach docker.exe unconverted.
cd "$root"
# A non-zero exit here is the measurement, not an error: capture it and carry on.
set +e
docker compose --profile baseline run --rm -T --name "$container" \
  -e SCRIPT="$script" -e DATASET="$dataset" -e OUT="$out" -e EXTRA_ARGS="$extra_args" \
  --entrypoint bash pandas -c "$inner" 2>&1 | tee -a "$log"
rc=${PIPESTATUS[0]}
set -e

# KEY=value anywhere on a line: the launcher logs its values inside a logger line.
field() { grep -o -m1 "\b$1=[^ ]*" "$log" | cut -d= -f2 || true; }
exit_code=$(field EXIT_CODE); seconds=$(field SECONDS_WALL)
peak=$(field PEAK_MIB); kills=$(field OOM_KILLS)
rss=$(field MAX_RSS_MIB); launcher=$(field LAUNCHER_RSS_MIB)
[[ -n $exit_code ]] || { log "ERROR: container did not report EXIT_CODE (docker rc=$rc)"; exit 1; }

[[ -f $measurements ]] || echo "utc,phase,scenario,engine,dataset,scale,cpus,mem_gb,run_type,run_n,seconds,cgroup_peak_mib,max_rss_mib,exit_code,oom_kills,log,notes" > "$measurements"
echo "$(date -u +%FT%TZ),$phase,promo_report,$engine,$dataset,$scale,2,2,$run_type,$run_n,$seconds,$peak,$rss,$exit_code,$kills,evidence/$tag.log,launcher_rss_mib=$launcher" >> "$measurements"
log "end exit_code=$exit_code seconds=$seconds cgroup_peak_mib=$peak max_rss_mib=$rss oom_kills=$kills"
exit "$exit_code"
