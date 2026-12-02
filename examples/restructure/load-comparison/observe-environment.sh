#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
exec python3 "$example_dir/observe_environment.py" "$@"
