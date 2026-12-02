#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
output=${1:?Usage: save-logs.sh /absolute/path/to/logs.log}
[[ "$output" == /* ]] || { echo 'Output path must be absolute.' >&2; exit 2; }
mkdir -p "$(dirname "$output")"
"$example_dir/compose.sh" logs --no-color > "$output"
