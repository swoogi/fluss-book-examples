#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
source "$example_dir/environment.sh"
exec "$E1_BASE_DIR/observe-metadata.sh" "$@"
