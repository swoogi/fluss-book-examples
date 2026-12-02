#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
evidence=${1:?Usage: run-smoke.sh /absolute/evidence-directory}
[[ "$evidence" == /* ]] || { echo 'Evidence path must be absolute' >&2; exit 2; }
mkdir -p "$evidence"
docker compose -f "$example_dir/docker-compose.yml" build jobmanager \
  >"$evidence/build.log" 2>&1
docker compose -f "$example_dir/docker-compose.yml" up -d --no-build \
  >"$evidence/up.log" 2>&1
python3 "$example_dir/check.py" smoke --evidence "$evidence" \
  --rest-url "http://127.0.0.1:${FLINK_UI_PORT:-18088}"
