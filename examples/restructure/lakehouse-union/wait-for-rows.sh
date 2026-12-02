#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
expected=${1:?Usage: wait-for-rows.sh expected/frozen.rows [timeout-seconds]}
timeout_seconds=${2:-180}
[[ -f "$example_dir/$expected" ]] || { echo "Missing expected rows: $expected" >&2; exit 2; }
[[ "$timeout_seconds" =~ ^[1-9][0-9]*$ ]] || { echo 'Timeout must be positive seconds.' >&2; exit 2; }
deadline=$((SECONDS + timeout_seconds))
last_output=
while (( SECONDS < deadline )); do
  if last_output=$("$example_dir/observe-lake.sh" 2>&1) && \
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
