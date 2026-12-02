#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
source "$example_dir/../../common/deadline.sh"
enforce_script_deadline 30 "$example_dir/observe-files.sh" "$@"
table_id=${1:?Usage: observe-files.sh TABLE_ID [SNAPSHOT_ID]}
snapshot_id=${2:-}
[[ "$table_id" =~ ^[0-9]+$ ]] || exit 2
[[ -z "$snapshot_id" || "$snapshot_id" =~ ^[0-9]+$ ]] || exit 2
base="/remote-data/kv/commerce/orders_current-$table_id/0"
if [[ -n "$snapshot_id" ]]; then
  base="$base/snap-$snapshot_id"
fi
files=$(docker compose -f "$example_dir/docker-compose.yml" exec -T tablet-server \
  sh -c 'if [ -d "$1" ]; then find "$1" -type f | sort; fi' sh "$base")
printf '[FILES] %s\n' "$base"
if [[ -n "$files" ]]; then printf '%s\n' "$files"; fi
count=$(awk 'NF { count++ } END { print count+0 }' <<<"$files")
if [[ -n "$snapshot_id" ]]; then
  printf 'snapshot_private_files=%s snapshot_id=%s\n' "$count" "$snapshot_id"
else
  printf 'table_snapshot_files=%s table_id=%s\n' "$count" "$table_id"
fi
