#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
source "$example_dir/../../common/deadline.sh"
enforce_script_deadline 120 "$example_dir/wait-tiering.sh" "$@"
metadata=$("$example_dir/observe-metadata.sh")
printf '%s\n' "$metadata"
table_id=$(sed -n 's/^table_id=//p' <<<"$metadata")
earliest=$(sed -n 's/^earliest_offset=//p' <<<"$metadata")
latest=$(sed -n 's/^latest_offset_exclusive=//p' <<<"$metadata")
[[ "$earliest" == 0 && "$latest" == 200 ]] || {
  echo 'ERROR: finish the fixed 200-row input before waiting for tiering' >&2
  exit 1
}
deadline=$((SECONDS + 120))
while (( SECONDS < deadline )); do
  state=$("$example_dir/storage-state.sh" "$table_id")
  remote_count=$(sed -n 's/^remote_log_objects=//p' <<<"$state")
  local_count=$(sed -n 's/^local_log_segments=//p' <<<"$state")
  remote_zero=$(sed -n 's/^remote_offset_zero_present=//p' <<<"$state")
  local_zero=$(sed -n 's/^local_offset_zero_present=//p' <<<"$state")
  if (( remote_count >= 2 && local_count >= 1 )) \
    && [[ "$remote_zero" == yes && "$local_zero" == no ]]; then
    printf '%s\n' "$state"
    echo 'tiering=observed remote_offset_zero=yes local_offset_zero=no'
    exit 0
  fi
  sleep 2
done
printf '%s\n' "${state:-no state collected}" >&2
echo 'ERROR: tiering conditions not observed within 120s' >&2
exit 1
