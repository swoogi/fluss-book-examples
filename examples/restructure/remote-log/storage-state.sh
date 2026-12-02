#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
source "$example_dir/../../common/deadline.sh"
enforce_script_deadline 60 "$example_dir/storage-state.sh" "$@"
compose=(docker compose -f "$example_dir/docker-compose.yml")
table_id=${1:-}
if [[ -z "$table_id" ]]; then
  metadata=$("$example_dir/observe-metadata.sh")
  printf '%s\n' "$metadata"
  table_id=$(sed -n 's/^table_id=//p' <<<"$metadata")
fi
[[ "$table_id" =~ ^[0-9]+$ ]] || exit 2
remote_base="rustfs/fluss/remote-data/log/commerce/order_event_archive-$table_id/0"
local_base="/tmp/fluss/data/commerce/order_event_archive-$table_id/log-0"
# rc alias writes only the ephemeral tool container's client configuration.
remote_json=$("${compose[@]}" run --rm --no-deps -T --entrypoint /bin/sh \
  rustfs-client -ec '
    rc alias set rustfs http://rustfs:9000 rustfsadmin rustfsadmin >/dev/null
    rc object ls --recursive --json "$1"
  ' sh "$remote_base")
remote_paths=$(python3 -c '
import json,sys
listing=json.load(sys.stdin)
if listing.get("truncated"):
    raise SystemExit("Object listing is truncated; inspect pagination before judging tiering")
for item in listing["items"]:
    if item["key"].endswith(".log"):
        print("s3://fluss/" + item["key"])
' <<<"$remote_json")
local_paths=$("${compose[@]}" exec -T tablet-server sh -ec '
  test -d "$1"
  find "$1" -type f -name "*.log" -print | sort
' sh "$local_base")
remote_count=$(awk 'NF { count++ } END { print count+0 }' <<<"$remote_paths")
local_count=$(awk 'NF { count++ } END { print count+0 }' <<<"$local_paths")
remote_zero=no
local_zero=no
if rg -q '/0{20}\.log$' <<<"$remote_paths"; then remote_zero=yes; fi
if rg -q '/0{20}\.log$' <<<"$local_paths"; then local_zero=yes; fi
printf 'table_id=%s bucket_id=0\n' "$table_id"
printf 'remote_bucket_path=%s\nlocal_bucket_path=%s\n' "$remote_base" "$local_base"
printf 'remote_log_objects=%s\nlocal_log_segments=%s\n' "$remote_count" "$local_count"
printf 'remote_offset_zero_present=%s\nlocal_offset_zero_present=%s\n' \
  "$remote_zero" "$local_zero"
while IFS= read -r path; do
  [[ -z "$path" ]] || printf 'remote_log_path=%s\n' "$path"
done <<<"$remote_paths"
while IFS= read -r path; do
  [[ -z "$path" ]] || printf 'local_log_path=%s\n' "$path"
done <<<"$local_paths"
