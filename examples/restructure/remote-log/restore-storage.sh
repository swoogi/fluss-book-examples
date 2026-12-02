#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
source "$example_dir/../../common/deadline.sh"
enforce_script_deadline 90 "$example_dir/restore-storage.sh" "$@"
compose=(docker compose -f "$example_dir/docker-compose.yml")
"${compose[@]}" start rustfs
deadline=$((SECONDS + 60))
while (( SECONDS < deadline )); do
  id=$("${compose[@]}" ps -q rustfs)
  if [[ -n "$id" ]] \
    && [[ $(docker inspect -f '{{.State.Health.Status}}' "$id") == healthy ]]; then
    echo 'storage=healthy; run fresh-reader.sh before the recovery read'
    exit 0
  fi
  sleep 2
done
echo 'ERROR: RustFS readiness not observed within 60s' >&2
exit 1
