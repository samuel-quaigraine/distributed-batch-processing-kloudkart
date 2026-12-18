# _lib.sh: shared helpers for the work/run/ scripts. Sourced, never run on its own.
#
# Every run script is run on the host from Git Bash (or any bash), project root or not:
#   bash work/run/<NN>_<stage>.sh <args>
# What this gives each script:
#   * strict mode, and the MSYS exports Git Bash needs so container paths are not rewritten;
#   * the project root as the working folder;
#   * log():        one UTC-stamped line to the console;
#   * need_dataset: accept only dev, history or scale_3.0x (config.NAMESPACES in work/jobs/config.py);
#   * only_dry_run: the optional argument may only be --dry-run;
#   * no_spark_job: refuse to start while a Spark job runs in the container (timings and the lake
#                   would both be disturbed; same guard as work/jobs/run_rebuild_once.sh);
#   * submit:       spark-submit a project script inside the spark container, its output kept in
#                   work/logs/run_<name>_<UTC time>.log, and its exit code returned.
# Edge cases: a missing or unknown dataset stops with exit 2; a failed spark-submit returns its own
# exit code, after its log is written.
set -euo pipefail
export MSYS2_ARG_CONV_EXCL='*' MSYS_NO_PATHCONV=1

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$ROOT"
JOBS=/home/jovyan/work/jobs
TESTS=/home/jovyan/work/tests

log() { printf '%s %s\n' "$(date -u +%FT%TZ)" "$*"; }

need_dataset() {
  case "${1:-}" in
    dev|history|scale_3.0x) ;;
    *) log "ERROR: dataset must be dev, history or scale_3.0x (got '${1:-}')"; exit 2 ;;
  esac
}

no_spark_job() {
  if docker compose exec -T spark pgrep -f "spark-submit|SparkSubmit" >/dev/null 2>&1; then
    log "ERROR: a Spark job is already running in the container; not starting"; exit 1
  fi
}

# only_dry_run <arg>: the optional last argument may be empty or --dry-run, nothing else
only_dry_run() {
  [[ -z ${1:-} || $1 == --dry-run ]] || { log "ERROR: the optional argument may only be --dry-run (got '$1')"; exit 2; }
}

# submit <log name> <container path of the script> [args...]
submit() {
  local name=$1; shift
  local logfile
  logfile="work/logs/run_${name}_$(date -u +%Y%m%dT%H%M%SZ).log"
  mkdir -p work/logs
  log "START $name: spark-submit $*  (log $logfile; 4 CPU / 6 GB container)"
  local t0 rc
  t0=$(date +%s)
  rc=0
  docker compose exec -T spark spark-submit "$@" 2>&1 | tee "$logfile" || rc=${PIPESTATUS[0]}
  log "END $name exit=$rc wall=$(( $(date +%s) - t0 )) s"
  return "$rc"
}
