#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
docker compose -f "$example_dir/docker-compose.yml" up -d --no-build >&2
rest_url=${FLINK_REST_URL:-http://127.0.0.1:${FLINK_UI_PORT:-18086}}
exec python3 "$example_dir/../lakehouse-union/wait-for-flink.py" --rest-url "$rest_url" "$@"
