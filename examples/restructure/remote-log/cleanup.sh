#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
evidence=${1:?Usage: cleanup.sh /absolute/evidence-directory}
[[ "$evidence" == /* ]] || exit 2
mkdir -p "$evidence"
source "$example_dir/../../common/deadline.sh"
compose=(docker compose -f "$example_dir/docker-compose.yml")
# Save logs before removing this example's services/network/data volumes.
run_with_timeout 30 "${compose[@]}" logs --no-color \
  >"$evidence/containers-before-cleanup.log" 2>&1
run_with_timeout 60 "${compose[@]}" down --volumes --remove-orphans
printf 'cleanup=complete host_evidence_retained=%s\n' "$evidence"
