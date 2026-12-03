#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
timeout_seconds=${1:-60}
[[ "$timeout_seconds" =~ ^[1-9][0-9]*$ ]] || { echo 'Timeout must be positive seconds.' >&2; exit 2; }
docker compose -f "$example_dir/docker-compose.yml" exec -T jobmanager \
  timeout "${timeout_seconds}s" java -cp '/opt/probe:/opt/flink/lib/*' LakeRows
