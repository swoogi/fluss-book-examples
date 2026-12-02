#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
output=${1:?Usage: save-logs.sh /absolute/path/to/container-logs.log}
[[ "$output" == /* ]] || { echo 'Output path must be absolute.' >&2; exit 2; }
mkdir -p "$(dirname "$output")"
docker compose -f "$example_dir/docker-compose.yml" logs --no-color > "$output"
