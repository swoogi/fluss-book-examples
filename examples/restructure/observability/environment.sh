#!/usr/bin/env bash
# Source only from E1 wrappers; preserve the actual Docker binary before PATH changes.
e1_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
export E1_EXAMPLE_DIR="$e1_dir"
export E1_BASE_DIR=$(cd "$e1_dir/../lakehouse-union" && pwd)
export E1_REAL_DOCKER=${E1_REAL_DOCKER:-$(command -v docker)}
export FLINK_UI_PORT=${FLINK_UI_PORT:-18085}
export FLINK_REST_URL=${FLINK_REST_URL:-http://127.0.0.1:$FLINK_UI_PORT}
export PATH="$e1_dir/bin:$PATH"
