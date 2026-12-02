#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
source "$example_dir/../../common/deadline.sh"
enforce_script_deadline 120 "$example_dir/snapshot-step.sh" "$@"
action=${1:?Usage: snapshot-step.sh record|next|expired|retained}
case "$action" in record|next|expired|retained) ;; *) exit 2 ;; esac
state_dir="${SNAPSHOT_STATE_DIR:-$example_dir/.runtime}"
[[ "$state_dir" == /* ]] || {
  echo 'ERROR: SNAPSHOT_STATE_DIR must be absolute' >&2; exit 2;
}
state_file="$state_dir/snapshot-state.tsv"
read_snapshot() {
  snapshot_table=$(sed -n 's/^table_id=//p' <<<"$output")
  read -r snapshot_current snapshot_offset <<<"$(sed -n \
    's/^snapshot_id=\([0-9][0-9]*\) log_offset=\([0-9][0-9]*\) referenced_files=.*/\1 \2/p' \
    <<<"$output")"
  for value in "$snapshot_table" "$snapshot_current" "$snapshot_offset"; do
    [[ "$value" =~ ^[0-9]+$ ]] || {
      echo 'ERROR: incomplete snapshot metadata response' >&2; exit 1;
    }
  done
}
if [[ "$action" == record ]]; then
  [[ ! -e "$state_file" ]] || {
    echo 'ERROR: snapshot baseline exists; keep it or use a fresh evidence directory' >&2
    exit 1
  }
  output=$("$example_dir/inspect.sh" wait -1 -1)
  printf '%s\n' "$output"
  read_snapshot
  files=$("$example_dir/observe-files.sh" "$snapshot_table" "$snapshot_current")
  printf '%s\n' "$files"
  private_count=$(sed -n 's/^snapshot_private_files=\([0-9]*\).*/\1/p' <<<"$files")
  [[ "$private_count" =~ ^[1-9][0-9]*$ ]] || {
    echo 'ERROR: completed snapshot private/metadata files are not visible' >&2; exit 1;
  }
  mkdir -p "$state_dir"
  printf '%s\n' "$output" > "$state_dir/baseline-metadata.log"
  printf '%s\n' "$files" > "$state_dir/baseline-files.log"
  printf '%s %s %s %s %s\n' "$snapshot_table" "$snapshot_current" \
    "$snapshot_current" "$snapshot_offset" 1 > "$state_file"
  printf 'SNAPSHOT_BASELINE table_id=%s snapshot_id=%s log_offset=%s observed=1\n' \
    "$snapshot_table" "$snapshot_current" "$snapshot_offset"
  exit 0
fi
[[ -f "$state_file" ]] || { echo 'ERROR: run snapshot-step.sh record first' >&2; exit 1; }
read -r table first previous before observed < "$state_file"
for value in "$table" "$first" "$previous" "$before" "$observed"; do
  [[ "$value" =~ ^[0-9]+$ ]] || { echo 'ERROR: invalid snapshot state' >&2; exit 1; }
done
if [[ "$action" == next ]]; then
  output=$("$example_dir/inspect.sh" wait "$previous" "$before")
  printf '%s\n' "$output"
  read_snapshot
  [[ "$snapshot_table" == "$table" ]] || { echo 'ERROR: table changed' >&2; exit 1; }
  (( snapshot_current > previous && snapshot_offset > before )) || exit 1
  "$example_dir/observe-files.sh" "$table" "$snapshot_current"
  observed=$((observed + 1))
  printf '%s %s %s %s %s\n' "$table" "$first" "$snapshot_current" \
    "$snapshot_offset" "$observed" > "$state_file"
  printf 'SNAPSHOT_COMPARE before_id=%s after_id=%s before_offset=%s after_offset=%s observed=%s\n' \
    "$previous" "$snapshot_current" "$before" "$snapshot_offset" "$observed"
  exit 0
fi
(( observed >= 3 )) || {
  echo 'ERROR: observe at least three distinct completed snapshots before retention' >&2
  exit 1
}
if [[ "$action" == retained ]]; then
  output=$("$example_dir/inspect.sh" status "$first")
  printf '%s\n' "$output"
  rg -Fq "snapshot_status=retained snapshot_id=$first" <<<"$output" || {
    echo 'ERROR: baseline not retained; check Coordinator retention config and active IDs' >&2
    exit 1
  }
  actual_table=$(sed -n 's/^table_id=//p' <<<"$output")
  [[ "$actual_table" == "$table" ]] || exit 1
  files=$("$example_dir/observe-files.sh" "$table" "$first")
  printf '%s\n' "$files"
  private_count=$(sed -n 's/^snapshot_private_files=\([0-9]*\).*/\1/p' <<<"$files")
  [[ "$private_count" =~ ^[1-9][0-9]*$ ]] || exit 1
  printf 'snapshot_retention=preserved retained_id=%s distinct_completed=%s\n' \
    "$first" "$observed"
  exit 0
fi
deadline=$((SECONDS + 90))
while (( SECONDS < deadline )); do
  output=$("$example_dir/inspect.sh" status "$first")
  printf '%s\n' "$output"
  actual_table=$(sed -n 's/^table_id=//p' <<<"$output")
  [[ "$actual_table" == "$table" ]] || { echo 'ERROR: table changed' >&2; exit 1; }
  files=$("$example_dir/observe-files.sh" "$table" "$first")
  printf '%s\n' "$files"
  if rg -Fq "snapshot_status=metadata_unavailable snapshot_id=$first" <<<"$output" \
    && rg -Fq "target_snapshot_active=false" <<<"$output" \
    && rg -Fq "snapshot_private_files=0 snapshot_id=$first" <<<"$files"; then
    "$example_dir/observe-files.sh" "$table"
    printf 'snapshot_retention=observed expired_id=%s distinct_completed=%s\n' \
      "$first" "$observed"
    exit 0
  fi
  sleep 1
done
echo 'ERROR: old metadata/private cleanup not observed within 90s; check active IDs, leases and logs' >&2
echo 'This observation deadline is not a product deletion deadline.' >&2
exit 1
