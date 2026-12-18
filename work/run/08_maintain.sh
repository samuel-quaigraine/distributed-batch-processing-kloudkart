#!/usr/bin/env bash
set -euo pipefail
# 08_maintain.sh: Iceberg maintenance of every curated table.
#
#   bash work/run/08_maintain.sh dev|history|scale_3.0x --dry-run   # list what would change; read only
#   bash work/run/08_maintain.sh dev|history|scale_3.0x             # WRITES THE LAKE
#
# Compacts small files, merges manifests, expires old snapshots (tagged ones are kept) and removes
# orphan files older than Iceberg's 24-hour guard (work/jobs/maintain_tables.py).
source "$(dirname "$0")/_lib.sh"

need_dataset "${1:-}"
ds=$1; dry=${2:-}
only_dry_run "$dry"
no_spark_job
submit "maintain_$ds" "$JOBS/maintain_tables.py" --dataset "$ds" ${dry:+"$dry"}
