#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
source "$example_dir/../../common/deadline.sh"
enforce_script_deadline 180 "$example_dir/start-cluster.sh" "$@"
compose_file="$example_dir/docker-compose.yml"
docker compose -f "$compose_file" up -d --no-build
deadline=$((SECONDS + 180))
while (( SECONDS < deadline )); do
  coordinator_logs=$(docker compose -f "$compose_file" logs --no-color coordinator-server)
  tablet_logs=$(docker compose -f "$compose_file" logs --no-color \
    tablet-server-0 tablet-server-1)
  overview=$(curl -fsS --max-time 3 \
    "http://127.0.0.1:${FLINK_UI_PORT:-18091}/overview" 2>/dev/null || true)
  if rg -Fq 'Registered Coordinator leader CoordinatorAddress' <<<"$coordinator_logs" \
    && rg -Fq 'Registered tablet server 0' <<<"$tablet_logs" \
    && rg -Fq 'Registered tablet server 1' <<<"$tablet_logs" \
    && rg -q '"taskmanagers"[[:space:]]*:[[:space:]]*1' <<<"$overview"; then
    echo 'cluster=ready tablet_server_ids=0,1 flink_taskmanagers=1'
    exit 0
  fi
  sleep 2
done
echo 'ERROR: cluster readiness deadline exceeded (180s); inspect compose logs' >&2
exit 1
