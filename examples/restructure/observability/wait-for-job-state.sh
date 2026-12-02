#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
source "$example_dir/environment.sh"
exec python3 "$E1_BASE_DIR/wait-for-job-state.py" "$@" --rest-url "$FLINK_REST_URL"
