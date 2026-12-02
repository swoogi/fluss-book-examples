#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
python3 "$example_dir/probe.py" read --evidence \
  "${1:?Usage: verify-read.sh /absolute/probe-evidence-directory}"
