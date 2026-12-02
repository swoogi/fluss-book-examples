#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
source "$example_dir/../../common/sql-client-output.sh"
file=${1:?Usage: run-sql.sh filename.sql}
[[ "$file" != */* && -f "$example_dir/sql/$file" ]] || exit 2
show_sql_input "$example_dir/sql/$file" "sql/$file"
docker compose -f "$example_dir/docker-compose.yml" --profile tools run --rm --no-deps -T \
  sql-client timeout "${SQL_CLIENT_TIMEOUT_SECONDS:-90}s" \
  /opt/flink/bin/sql-client.sh -f "/work/sql/$file" 2>&1 | format_sql_client_output
