#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
job_id=${1:?Usage: cancel-tiering.sh JOB_ID}
[[ "$job_id" =~ ^[0-9a-f]{32}$ ]] || { echo 'Expected a 32-character Flink job ID.' >&2; exit 2; }
python3 - "$job_id" "${FLINK_REST_URL:-http://127.0.0.1:18084}" <<'PY'
import sys
import urllib.request
job_id, rest = sys.argv[1:]
request = urllib.request.Request(
    f"{rest}/jobs/{job_id}?mode=cancel", method="PATCH")
with urllib.request.urlopen(request, timeout=10) as response:
    response.read()
PY
"$example_dir/wait-for-job-state.py" "$job_id" CANCELED --timeout 60 \
  --rest-url "${FLINK_REST_URL:-http://127.0.0.1:18084}"
