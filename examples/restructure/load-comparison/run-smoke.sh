#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
# Whole six-run mutation path; shares the same implementation as direct comparison.
exec "$example_dir/run-comparison.sh" "$@"
