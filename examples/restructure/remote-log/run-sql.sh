#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
source "$example_dir/../../common/sql-client-output.sh"
source "$example_dir/../../common/deadline.sh"
file=${1:?Usage: run-sql.sh sql/file.sql}
[[ "$file" == sql/*.sql && "$file" != *..* && -f "$example_dir/$file" ]] || exit 2
show_sql_input "$example_dir/$file" "$file"
run_with_timeout "$(( ${SQL_CLIENT_TIMEOUT_SECONDS:-120} + 15 ))" \
  docker compose -f "$example_dir/docker-compose.yml" run --rm --no-deps -T \
  sql-client timeout --kill-after=5s "${SQL_CLIENT_TIMEOUT_SECONDS:-120}s" \
  /opt/flink/bin/sql-client.sh -f "/work/$file" 2>&1 \
  | format_sql_client_output
