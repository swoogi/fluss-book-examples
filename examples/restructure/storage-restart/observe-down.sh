#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
SQL_CLIENT_TIMEOUT_SECONDS="${SQL_CLIENT_TIMEOUT_SECONDS:-35}" \
  "$example_dir/run-sql.sh" observe-current.sql
