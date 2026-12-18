#!/usr/bin/env bash
set -euo pipefail
# 00_start.sh: start the containers and prove the Spark container is fit to measure (Phase 0).
#
#   bash work/run/00_start.sh
#
# Needs .env (copy .env.example; set COHORT and JUPYTER_TOKEN). Starts the compose services, shows
# their state (iceberg-jar "exited (0)", spark "running"), then runs work/jobs/check_environment.py:
# pinned CPUs and memory, Iceberg loaded, catalog lake defined. Writes nothing to the lake.
# Edge cases: no .env -> exit 2 before anything starts.
source "$(dirname "$0")/_lib.sh"

[[ -f .env ]] || { log "ERROR: no .env; run: cp .env.example .env, then set COHORT and JUPYTER_TOKEN"; exit 2; }
log "START containers"
docker compose up -d
docker compose ps
submit check_environment "$JOBS/check_environment.py"
