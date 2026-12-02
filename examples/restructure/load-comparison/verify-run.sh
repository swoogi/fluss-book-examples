#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
run_id=${1:?Usage: verify-run.sh RUN_ID MAX_APP_IN_FLIGHT /absolute/new-result-dir}
cap=${2:?Missing cap}
result=${3:?Missing observation directory}
[[ "$run_id" =~ ^[ab][0-9]{2}$ ]] || exit 2
[[ "$cap" == 1 || "$cap" == 64 ]] || exit 2
[[ "$result" == /* ]] || exit 2
mkdir -p "$result"
[[ ! -e "$result/verification-$run_id.json" && ! -e "$result/failure-$run_id.json" ]] || exit 2
export E3_RESULT_DIR="$result"
"$example_dir/compose.sh" run --rm --no-deps -T \
  benchmark-client verify "$run_id" "$cap"
