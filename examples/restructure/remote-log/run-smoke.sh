#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
evidence=${1:?Usage: run-smoke.sh /absolute/evidence-directory}
[[ "$evidence" == /* ]] || exit 2
mkdir -p "$evidence"
if [[ -n "$(ls -A "$evidence")" ]]; then
  echo 'ERROR: use a new, empty evidence directory for each run' >&2
  exit 2
fi
compose=(docker compose -f "$example_dir/docker-compose.yml")
# This orchestration changes state. The stage observers used below do not.
finish() {
  local status=$?
  trap - EXIT
  "$example_dir/cleanup.sh" "$evidence" >"$evidence/cleanup.log" 2>&1 \
    || { echo 'Cleanup failed; see cleanup.log' >&2; status=1; }
  exit "$status"
}
existing=$("${compose[@]}" ps -a -q)
[[ -z "$existing" ]] || {
  echo 'ERROR: use cleanup.sh and start from an empty example environment' >&2
  exit 1
}
trap finish EXIT
"${compose[@]}" build jobmanager >"$evidence/build.log" 2>&1
"$example_dir/start-cluster.sh" | tee "$evidence/start.log"
"$example_dir/run-sql.sh" sql/01-create.sql | tee "$evidence/ddl.log"
"$example_dir/observe-metadata.sh" | tee "$evidence/metadata-empty.log"
"$example_dir/run-sql.sh" sql/02-input.sql | tee "$evidence/input.log"
"$example_dir/storage-state.sh" | tee "$evidence/storage-after-input.log"
"$example_dir/wait-tiering.sh" | tee "$evidence/tiered.log"
"$example_dir/fresh-reader.sh" "$evidence/healthy"
"$example_dir/verify-read.sh" "$evidence/healthy"
"$example_dir/stop-storage.sh" | tee "$evidence/storage-stop.log"
"$example_dir/fresh-reader.sh" "$evidence/unavailable"
"$example_dir/expect-remote-unavailable.sh" "$evidence/unavailable"
"$example_dir/restore-storage.sh" | tee "$evidence/storage-restore.log"
"$example_dir/fresh-reader.sh" "$evidence/recovered"
"$example_dir/verify-read.sh" "$evidence/recovered" "$evidence/healthy"
"$example_dir/storage-state.sh" | tee "$evidence/storage-after-recovery.log"
echo 'smoke=completed author_review=pending' | tee "$evidence/summary.txt"
