#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
source "$example_dir/../../common/deadline.sh"
enforce_script_deadline 30 "$example_dir/observe-assignment.sh" "$@"
compose_file="$example_dir/docker-compose.yml"
echo '[CoordinatorServer: current table ID]'
assignment_line=$(docker compose -f "$compose_file" logs --no-color coordinator-server \
  | rg -F 'New table: commerce.order_events_by_day' | tail -1)
printf '%s\n' "$assignment_line"
table_id=$(sed -E 's/.* with id ([0-9]+),.*/\1/' <<<"$assignment_line")
[[ "$table_id" =~ ^[0-9]+$ ]] || {
  echo 'ERROR: cannot extract current table ID; inspect coordinator logs' >&2; exit 1;
}
for server_id in 0 1; do
  echo "[TabletServer $server_id: leader announcements for table $table_id]"
  docker compose -f "$compose_file" logs --no-color "tablet-server-$server_id" \
    | rg -F "TabletServer $server_id becomes leader for bucket" \
    | rg -F "TableBucket{tableId=$table_id,"
  echo "[TabletServer $server_id: local tablet directories]"
  docker compose -f "$compose_file" exec -T "tablet-server-$server_id" \
    sh -c "find /tmp/fluss/data/commerce/order_events_by_day-$table_id \
      -type d -name 'log-*' | sort"
done
