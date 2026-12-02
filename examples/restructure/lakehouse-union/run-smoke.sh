#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
evidence=${1:?Usage: run-smoke.sh /absolute/evidence-directory}
[[ "$evidence" == /* ]] || { echo 'Evidence path must be absolute.' >&2; exit 2; }
mkdir -p "$evidence"
python3 "$example_dir/run-smoke.py" --evidence "$evidence" \
  --rest-url "${FLINK_REST_URL:-http://127.0.0.1:${FLINK_UI_PORT:-18084}}"
