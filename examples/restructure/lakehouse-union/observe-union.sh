#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
"$example_dir/run-sql.sh" 03-observe-union.sql
