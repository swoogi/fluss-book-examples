#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
expected=${1:?Usage: wait-for-rows.sh expected/frozen.rows [timeout-seconds]}
timeout_seconds=${2:-180}
[[ -f "$example_dir/$expected" ]] || { echo "Missing expected rows: $expected" >&2; exit 2; }
[[ "$timeout_seconds" =~ ^[1-9][0-9]*$ ]] || { echo 'Timeout must be positive seconds.' >&2; exit 2; }
source "$example_dir/../../common/deadline.sh"
enforce_script_deadline "$timeout_seconds" "$example_dir/wait-for-rows.sh" "$@"
deadline=$((SECONDS + timeout_seconds))
last_output=
while (( (remaining = deadline - SECONDS) > 0 )); do
  # Bound the remote Java process as well as the host-side Docker client.
  if (( remaining > 60 )); then remaining=60; fi
  if last_output=$("$example_dir/observe-lake.sh" "$remaining" 2>&1) &&
     (( SECONDS < deadline )) && \
     diff -u "$example_dir/$expected" <(printf '%s\n' "$last_output" | awk '/^ord-/'); then
    printf '%s\n' "$last_output"
    printf 'Lake rows matched %s.\n' "$expected"
    exit 0
  fi
  sleep 2
done
printf 'Timed out after %ss waiting for %s. Last observation:\n%s\n' \
  "$timeout_seconds" "$expected" "$last_output" >&2
exit 1
