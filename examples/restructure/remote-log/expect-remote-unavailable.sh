#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
python3 "$example_dir/probe.py" failure --evidence \
  "${1:?Usage: expect-remote-unavailable.sh /absolute/probe-evidence-directory}"
