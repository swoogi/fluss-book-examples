#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
source "$example_dir/../../common/deadline.sh"
enforce_script_deadline 100 "$example_dir/fresh-reader.sh" "$@"
evidence=${1:?Usage: fresh-reader.sh /absolute/probe-evidence-directory}
[[ "$evidence" == /* ]] || exit 2
mkdir -p "$evidence"
if [[ -n "$(ls -A "$evidence")" ]]; then
  echo 'ERROR: use a new, empty evidence directory for each run' >&2
  exit 2
fi
compose=(docker compose -f "$example_dir/docker-compose.yml")
old_id=$("${compose[@]}" ps -q taskmanager)
"${compose[@]}" up -d --no-build --no-deps --force-recreate taskmanager
new_id=$("${compose[@]}" ps -q taskmanager)
[[ -n "$new_id" && "$new_id" != "$old_id" ]] || {
  echo 'ERROR: TaskManager container was not recreated' >&2; exit 1;
}
python3 "$example_dir/probe.py" reader-ready --evidence "$evidence"
printf 'fresh_reader_previous_container=%s\nfresh_reader_container=%s\n' \
  "$old_id" "$new_id" | tee "$evidence/fresh-reader.log"
